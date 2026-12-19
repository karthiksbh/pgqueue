"""Chaos test: real workers, hit at random while they work.

    python manage.py chaos --jobs 100000 --workers 8 --mode kill
    python manage.py chaos --target k8s --jobs 20000 --mode mixed   # ./pgqueue-k8s chaos

Enqueues `--jobs` chaos jobs (example.shop.tasks.chaos_job), then keeps hitting a
random worker until the queue drains.

Local workers (`--target local`, the default) are processes this command starts:

- kill: SIGKILL (`kill -9`), then a replacement starts. No cleanup at all.
- term: SIGTERM, the graceful stop a deploy sends, then a replacement starts.
- stop: SIGSTOP for longer than the lease, then SIGCONT. The frozen worker wakes
  up holding jobs that were reclaimed meanwhile: what fencing is for.

Kubernetes workers (`--target k8s`) are the pods of the `worker` Deployment
(k8s/workers/); kubectl must point at the cluster and this command at its
Postgres (./pgqueue-k8s chaos sets up both):

- kill: SIGKILL the worker process from its k3d node, as an OOM kill or a node
  failure would (a pod delete can't do this, see `delete`), then remove the dead
  pod so a fresh one replaces it. Restarting in place instead would push pods
  that are killed every few seconds into CrashLoopBackOff, idling them.
- delete: `kubectl delete pod --force --grace-period=0`. Despite the name, the
  kubelet still sends SIGTERM and allows a moment to stop, so this is usually
  a graceful stop.
- term: a normal pod delete: SIGTERM, then the Deployment replaces the pod.
- rollout: `kubectl rollout restart`, i.e. a deploy, waiting until it finishes.
- scale: scale the Deployment to 1-4 pods; scaling down stops pods gracefully.
- mixed: any of the above, at random.

Then it checks, straight from the database:

- every job succeeded and every effect exists (nothing lost);
- no attempt ran twice (no two workers ever claimed the same job at once);
- every stored result came from the attempt that held the lease (fencing);
- re-runs stay within what the crashes can explain: up to `--concurrency`
  in-flight jobs per kill or freeze, and none at all for graceful stops.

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
from collections import Counter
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
_MODES = {
    "local": ["kill", "term", "stop"],
    "k8s": ["kill", "delete", "term", "rollout", "scale", "mixed"],
}
_CRASHES = ("kill", "stop", "delete")  # hits that may leave in-flight jobs to be re-run
# Run inside a k3d node container: SIGKILL the worker process of pod "$1", exit 1
# if there's none (say, mid-restart). The kubelet sets HOSTNAME to the pod name,
# which tells the pods on a node apart.
_KILL_WORKER_OF_POD = (
    'killed=1; for p in /proc/[0-9]*; do { tr "\\0" "\\n" < "$p/environ"; } 2>/dev/null'
    ' | grep -qx "HOSTNAME=$1" && tr "\\0" " " < "$p/cmdline" | grep -q pgqueue_worker'
    ' && kill -9 "${p#/proc/}" && killed=0; done; exit $killed'
)


class Command(BaseCommand):
    help = "Hit workers at random while they work; verify no job is lost or doubled."

    def add_arguments(self, parser: ArgumentParser) -> None:
        parser.add_argument("--target", choices=list(_MODES), default="local")
        parser.add_argument("--jobs", type=int, default=100_000)
        parser.add_argument("--workers", type=int, default=8, help="local worker processes")
        parser.add_argument("--concurrency", type=int, default=4, help="threads per worker")
        parser.add_argument("--mode", choices=sorted({m for ms in _MODES.values() for m in ms}))
        parser.add_argument("--every", type=float, default=3.0, help="mean seconds between hits")
        parser.add_argument("--lease", type=float, default=5.0, help="local worker lease, seconds")
        parser.add_argument("--namespace", default="pgqueue", help="k8s namespace")
        parser.add_argument("--timeout", type=float, default=3600, help="seconds")
        parser.add_argument("--out", type=Path, default=Path(settings.BASE_DIR) / "bench/results")

    def handle(self, *args: Any, **opts: Any) -> None:
        opts["mode"] = opts["mode"] or _MODES[opts["target"]][0]
        if opts["mode"] not in _MODES[opts["target"]]:
            raise CommandError(f"--target {opts['target']} supports {_MODES[opts['target']]}")
        opts["out"].mkdir(parents=True, exist_ok=True)
        stamp = f"{timezone.now():%Y%m%d-%H%M%S}-{opts['target']}-{opts['mode']}"
        log = opts["out"] / f"chaos-{stamp}-workers.log"

        _reset()
        _enqueue(opts["jobs"])
        workers = _LocalWorkers(opts, log) if opts["target"] == "local" else _Pods(opts)
        self.stdout.write(
            f"{opts['jobs']} jobs, {workers.describe()}, {opts['mode']} ~{opts['every']}s"
        )
        try:
            hits, crashes, seconds = self._chaos(opts, workers)
        finally:
            workers.close()
        report = _verify(
            opts, workers=workers.describe(), hits=hits, crashes=crashes, seconds=seconds, log=log
        )

        for key, value in report.items():
            if key != "passed":
                self.stdout.write(f"  {key:<34} {value}")
        path = opts["out"] / f"chaos-{stamp}.json"
        path.write_text(json.dumps(report, indent=2))
        self.stdout.write(f"Saved {path}")
        if not report["passed"]:
            raise CommandError("FAILED")
        self.stdout.write(self.style.SUCCESS("PASSED: nothing lost, nothing doubled"))

    def _chaos(
        self, opts: dict[str, Any], workers: "_LocalWorkers | _Pods"
    ) -> tuple[Counter[str], int, float]:
        """Hits a random worker now and then until the queue drains.

        Returns:
            (hits by kind, workers that died on their own, seconds to drain).
        """
        unfinished = Job.objects.filter(
            queue=chaos_job.queue, status__in=[Status.QUEUED, Status.RUNNING]
        )
        hits: Counter[str] = Counter()
        crashes = 0
        started = time.monotonic()
        while unfinished.exists():
            if time.monotonic() - started > opts["timeout"]:
                raise CommandError("timed out before the queue drained")
            time.sleep(random.uniform(0.5, 1.5) * opts["every"])  # noqa: S311
            crashes += workers.replace_crashed()
            if not unfinished.exists():
                break
            if kind := workers.hit(opts["mode"]):
                hits[kind] += 1
            done = opts["jobs"] - unfinished.count()
            self.stdout.write(f"  {done}/{opts['jobs']} done, {kind or 'no worker to hit'}")
        return hits, crashes, time.monotonic() - started


class _LocalWorkers:
    """Worker processes started and hit by this command."""

    def __init__(self, opts: dict[str, Any], log: Path) -> None:
        self._opts = opts
        self._command = [
            sys.executable, str(Path(settings.BASE_DIR) / "manage.py"), "pgqueue_worker",
            "--queues", chaos_job.queue, "--concurrency", str(opts["concurrency"]),
            "--lease", str(opts["lease"]), "--shutdown-timeout", "10", "--poll-interval", "0.5",
        ]  # fmt: skip
        # The workers must use this database even under pytest, where it's a test copy.
        self._env = {**os.environ, "PGDATABASE": connection.settings_dict["NAME"]}
        self._sink = log.open("ab")
        self._procs = [self._spawn() for _ in range(opts["workers"])]

    def describe(self) -> str:
        return f"{self._opts['workers']} processes x {self._opts['concurrency']} threads"

    def _spawn(self) -> subprocess.Popen[bytes]:
        return subprocess.Popen(  # noqa: S603 - fixed argv
            self._command,
            cwd=settings.BASE_DIR,
            env=self._env,
            stdout=self._sink,
            stderr=self._sink,
        )

    def replace_crashed(self) -> int:
        """Restarts workers that died without being hit (a bug); returns how many."""
        crashed = [i for i, proc in enumerate(self._procs) if proc.poll() is not None]
        for i in crashed:
            self._procs[i] = self._spawn()
        return len(crashed)

    def hit(self, mode: str) -> str:
        i = random.randrange(len(self._procs))  # noqa: S311
        proc = self._procs[i]
        if mode == "stop":
            proc.send_signal(signal.SIGSTOP)
            time.sleep(self._opts["lease"] + 2)  # long enough for its leases to be reaped
            proc.send_signal(signal.SIGCONT)
            return mode
        if mode == "kill":
            proc.kill()
        else:
            proc.terminate()
        proc.wait()
        self._procs[i] = self._spawn()
        return mode

    def close(self) -> None:
        for proc in self._procs:
            proc.send_signal(signal.SIGCONT)
            proc.terminate()
        for proc in self._procs:
            try:
                proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        self._sink.close()


class _Pods:
    """The pods of the `worker` Deployment, hit through kubectl (and docker, for kill)."""

    _DEPLOYMENT = "deploy/worker"

    def __init__(self, opts: dict[str, Any]) -> None:
        self._namespace = opts["namespace"]
        self._replicas = int(self._kubectl("get", self._DEPLOYMENT, "-o=jsonpath={.spec.replicas}"))
        self._concurrency = opts["concurrency"]

    def describe(self) -> str:
        return f"Kubernetes, {self._replicas} pods x {self._concurrency} threads"

    def _kubectl(self, *args: str) -> str:
        return subprocess.run(  # noqa: S603 - fixed argv; S607: kubectl from PATH, by design
            ["kubectl", "-n", self._namespace, *args],  # noqa: S607
            check=True, capture_output=True, text=True, timeout=600,
        ).stdout  # fmt: skip

    def _live_pods(self) -> list[str]:
        pods = json.loads(self._kubectl("get", "pods", "-l", "app=worker", "-o", "json"))
        return [
            p["metadata"]["name"] for p in pods["items"] if "deletionTimestamp" not in p["metadata"]
        ]

    def _sigkill_worker(self, pod: str) -> bool:
        node = self._kubectl("get", "pod", pod, "-o=jsonpath={.spec.nodeName}")
        return self._node_exec(node, "sh", "-c", _KILL_WORKER_OF_POD, "sh", pod)

    def _node_exec(self, node: str, *argv: str) -> bool:
        # k3d nodes are docker containers named after the node.
        command = ["docker", "exec", node, *argv]
        return subprocess.run(command, check=False, timeout=60).returncode == 0  # noqa: S603 - fixed argv

    def replace_crashed(self) -> int:
        return 0  # Kubernetes restarts containers and replaces pods itself

    def hit(self, mode: str) -> str | None:
        """Hits the cluster once; returns what was done, or None if no pod was up."""
        if mode == "mixed":
            kinds, weights = ["kill", "delete", "term", "scale", "rollout"], [4, 2, 2, 2, 1]
            mode = random.choices(kinds, weights)[0]  # noqa: S311
        if mode == "rollout":
            self._kubectl("rollout", "restart", self._DEPLOYMENT)
            self._kubectl("rollout", "status", self._DEPLOYMENT, "--timeout=5m")
        elif mode == "scale":
            replicas = random.randint(1, 4)  # noqa: S311
            self._kubectl("scale", self._DEPLOYMENT, f"--replicas={replicas}")
        else:
            if not (pods := self._live_pods()):
                return None
            pod = random.choice(pods)  # noqa: S311
            if mode == "kill" and not self._sigkill_worker(pod):
                return None
            force = ["--force", "--grace-period=0"] if mode == "delete" else ["--wait=false"]
            self._kubectl("delete", "pod", pod, *force)
        return mode

    def close(self) -> None:
        self._kubectl("scale", self._DEPLOYMENT, f"--replicas={self._replicas}")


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
    opts: dict[str, Any],
    *,
    workers: str,
    hits: Counter[str],
    crashes: int,
    seconds: float,
    log: Path,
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
    allowed = sum(hits[kind] for kind in _CRASHES) * opts["concurrency"]
    report: dict[str, Any] = {
        "target": opts["target"],
        "mode": opts["mode"],
        "jobs": jobs,
        "workers": workers,
        "hits": ", ".join(f"{kind} {n}" for kind, n in sorted(hits.items())) or "none",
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
    }
    if opts["target"] == "local":  # pod logs vanish with the pods, so only count locally
        report["stale results rejected by fencing"] = log.read_text(errors="replace").count(
            "lease lost; result discarded"
        )
    report["passed"] = (
        report["succeeded"] == effects == jobs
        and crashes == double_claims == stale_results == 0
        and re_runs <= allowed
    )
    return report
