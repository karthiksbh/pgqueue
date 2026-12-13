"""Chaos test: real worker processes, killed at random while they work.

    python manage.py chaos --jobs 100000 --workers 8 --mode kill

Enqueues `--jobs` chaos jobs (example.shop.tasks.chaos_job), runs `--workers`
worker processes, and keeps hitting a random one until the queue drains:

- kill: SIGKILL (`kill -9`), then a replacement starts. No cleanup at all.
- term: SIGTERM, the graceful stop a deploy sends, then a replacement starts.
- stop: SIGSTOP for longer than the lease, then SIGCONT. The frozen worker wakes
  up holding jobs that were reclaimed meanwhile: what fencing is for.

Then it checks, straight from the database:

- every job succeeded and every effect exists (nothing lost);
- no attempt ran twice (no two workers ever claimed the same job at once);
- every stored result came from the attempt that held the lease (fencing);
- re-runs stay within what the crashes can explain: up to `--concurrency`
  in-flight jobs per crash, and none at all for graceful stops.

Results are saved as JSON under bench/results/.
"""

import json
import os
import random
import signal
import subprocess
import sys
import time
from argparse import ArgumentParser
from pathlib import Path
from typing import Any

from django.conf import settings
from django.core.management.base import BaseCommand, CommandError
from django.db import connection
from django.db.models import Count
from django.utils import timezone

from example.shop.models import ChaosEffect, ChaosExecution
from example.shop.tasks import chaos_job
from pgqueue.db import notify
from pgqueue.models import Job

Status = Job.Status
_BATCH = 5000


class Command(BaseCommand):
    help = "Kill worker processes at random while they work; verify no job is lost or doubled."

    def add_arguments(self, parser: ArgumentParser) -> None:
        parser.add_argument("--jobs", type=int, default=100_000)
        parser.add_argument("--workers", type=int, default=8)
        parser.add_argument("--concurrency", type=int, default=4, help="threads per worker")
        parser.add_argument("--mode", choices=["kill", "term", "stop"], default="kill")
        parser.add_argument("--every", type=float, default=3.0, help="mean seconds between hits")
        parser.add_argument("--lease", type=float, default=5.0, help="worker lease, seconds")
        parser.add_argument("--timeout", type=float, default=3600, help="seconds")
        parser.add_argument("--out", type=Path, default=Path(settings.BASE_DIR) / "bench/results")

    def handle(self, *args: Any, **opts: Any) -> None:
        opts["out"].mkdir(parents=True, exist_ok=True)
        stamp = f"{timezone.now():%Y%m%d-%H%M%S}-{opts['mode']}"
        log = opts["out"] / f"chaos-{stamp}-workers.log"

        _reset()
        _enqueue(opts["jobs"])
        self.stdout.write(
            f"{opts['jobs']} jobs, {opts['workers']} workers x {opts['concurrency']} threads, "
            f"{opts['mode']} one every ~{opts['every']}s"
        )
        hits, crashes, seconds = self._chaos(opts, log)
        report = _verify(opts, hits=hits, crashes=crashes, seconds=seconds, log=log)

        for key, value in report.items():
            if key != "passed":
                self.stdout.write(f"  {key:<34} {value}")
        path = opts["out"] / f"chaos-{stamp}.json"
        path.write_text(json.dumps(report, indent=2))
        self.stdout.write(f"Saved {path}")
        if not report["passed"]:
            raise CommandError("FAILED")
        self.stdout.write(self.style.SUCCESS("PASSED: nothing lost, nothing doubled"))

    def _chaos(self, opts: dict[str, Any], log: Path) -> tuple[int, int, float]:
        """Runs the workers until the queue drains, hitting one at random now and then.

        Returns:
            (workers hit, workers that died on their own, seconds to drain).
        """
        command = [
            sys.executable, str(Path(settings.BASE_DIR) / "manage.py"), "pgqueue_worker",
            "--queues", chaos_job.queue, "--concurrency", str(opts["concurrency"]),
            "--lease", str(opts["lease"]), "--shutdown-timeout", "10", "--poll-interval", "0.5",
        ]  # fmt: skip
        # The workers must use this database even under pytest, where it's a test copy.
        env = {**os.environ, "PGDATABASE": connection.settings_dict["NAME"]}
        with log.open("ab") as sink:

            def spawn() -> subprocess.Popen[bytes]:
                return subprocess.Popen(  # noqa: S603 - fixed argv
                    command, cwd=settings.BASE_DIR, env=env, stdout=sink, stderr=sink
                )

            procs = [spawn() for _ in range(opts["workers"])]
            unfinished = Job.objects.filter(
                queue=chaos_job.queue, status__in=[Status.QUEUED, Status.RUNNING]
            )
            hits = crashes = 0
            started = time.monotonic()
            try:
                while unfinished.exists():
                    if time.monotonic() - started > opts["timeout"]:
                        raise CommandError("timed out before the queue drained")
                    time.sleep(random.uniform(0.5, 1.5) * opts["every"])  # noqa: S311
                    for i, proc in enumerate(procs):
                        if proc.poll() is not None:  # died without being hit: a bug
                            crashes += 1
                            procs[i] = spawn()
                    if not unfinished.exists():
                        break
                    i = random.randrange(len(procs))  # noqa: S311
                    procs[i] = _hit(procs[i], opts["mode"], opts["lease"], spawn)
                    hits += 1
                    left = unfinished.count()
                    self.stdout.write(f"  {opts['jobs'] - left}/{opts['jobs']} done, {hits} hits")
                seconds = time.monotonic() - started
            finally:
                for proc in procs:
                    proc.send_signal(signal.SIGCONT)
                    proc.terminate()
                for proc in procs:
                    try:
                        proc.wait(timeout=15)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait()
        return hits, crashes, seconds


def _hit(
    proc: subprocess.Popen[bytes], mode: str, lease: float, spawn: Any
) -> subprocess.Popen[bytes]:
    """Hits one worker and returns the process that takes its place."""
    if mode == "stop":
        proc.send_signal(signal.SIGSTOP)
        time.sleep(lease + 2)  # long enough for its leases to expire and be reaped
        proc.send_signal(signal.SIGCONT)
        return proc
    if mode == "kill":
        proc.kill()
    else:
        proc.terminate()
    proc.wait()
    return spawn()


def _reset() -> None:
    Job.objects.filter(queue=chaos_job.queue).delete()
    ChaosExecution.objects.all().delete()
    ChaosEffect.objects.all().delete()


def _enqueue(jobs: int) -> None:
    # Bulk inserts rather than chaos_job.enqueue(): 100k round trips would take minutes.
    for start in range(0, jobs, _BATCH):
        Job.objects.bulk_create(
            Job(
                queue=chaos_job.queue,
                task=chaos_job.name,
                args=[n],
                max_attempts=chaos_job.retries + 1,
            )
            for n in range(start, min(start + _BATCH, jobs))
        )
    notify(chaos_job.queue)


def _verify(
    opts: dict[str, Any], *, hits: int, crashes: int, seconds: float, log: Path
) -> dict[str, Any]:
    jobs = opts["jobs"]
    queue = Job.objects.filter(queue=chaos_job.queue)
    executions = ChaosExecution.objects.count()
    effects = ChaosEffect.objects.count()
    double_claims = (
        ChaosExecution.objects.values("n", "attempt").annotate(c=Count("id")).filter(c__gt=1)
    ).count()
    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT count(*) FROM pgqueue_job WHERE queue = %s AND status = 'succeeded'"
            " AND (result->>'attempt')::int IS DISTINCT FROM attempts",
            [chaos_job.queue],
        )
        (stale_results,) = cursor.fetchone()
    re_runs = executions - effects
    allowed = 0 if opts["mode"] == "term" else hits * opts["concurrency"]
    report: dict[str, Any] = {
        "mode": opts["mode"],
        "jobs": jobs,
        "workers x threads": f"{opts['workers']} x {opts['concurrency']}",
        "lease (s)": opts["lease"],
        "workers hit": hits,
        "workers died unexpectedly": crashes,
        "seconds to drain": round(seconds, 1),
        "jobs/s": round(jobs / seconds, 1),
        "succeeded": queue.filter(status=Status.SUCCEEDED).count(),
        "dead": queue.filter(status=Status.DEAD).count(),
        "effects (expect = jobs)": effects,
        "lost (no effect)": jobs - effects,
        "executions": executions,
        "re-runs": re_runs,
        "re-runs allowed": allowed,
        "attempts run twice": double_claims,
        "results from a stale attempt": stale_results,
        "stale results rejected by fencing": log.read_text(errors="replace").count(
            "lease lost; result discarded"
        ),
    }
    report["passed"] = (
        report["succeeded"] == effects == jobs
        and crashes == double_claims == stale_results == 0
        and re_runs <= allowed
    )
    return report
