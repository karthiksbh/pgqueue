"""PGQueue vs Celery + Redis: the same tasks on the same machine.

    docker compose --profile bench up -d
    uv run --group bench python bench/run.py                 # everything, ~10 minutes
    uv run --group bench python bench/run.py latency         # one measure

Measures:

- enqueue: jobs/s from 1 and 8 producer threads, one job per call, each committed;
- throughput: no-op jobs/s with 1, 4 and 8 worker processes x 4 threads, timed
  from the first job done to the last, so worker start-up isn't counted;
- latency: enqueue -> start for jobs arriving at idle workers, p50/p99
  (PGQueue with LISTEN/NOTIFY and with polling alone);
- recovery: how long the job of a `kill -9`ed worker waits before it runs again,
  and whether a healthy long job is ever handed to a second worker.

Both sides run quietly (warnings only) and Celery uses `acks_late`, so a crash
means a re-run on both. Results are saved as JSON under bench/results/.
"""

import json
import os
import random
import statistics
import subprocess
import sys
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "example.settings")
os.environ["DEBUG"] = "0"  # DEBUG records every query
import django  # noqa: E402

django.setup()

from django.db import connection  # noqa: E402
from django.utils import timezone  # noqa: E402

from bench import celery_app  # noqa: E402
from example.shop.tasks import bench_noop, bench_slow, bench_stamp  # noqa: E402
from pgqueue.db import db_now, notify  # noqa: E402
from pgqueue.models import Job  # noqa: E402

THREADS = 4  # per worker process, on both sides
QUEUE = "bench"
OUT = ROOT / "bench/results"
_ENV = {**os.environ, "PGQUEUE_LOG_LEVEL": "WARNING"}
_redis = celery_app.store
_UNFINISHED = [Job.Status.QUEUED, Job.Status.RUNNING]
_log = None


# --- the two queues behind one interface ---------------------------------------------


class _PGQueue:
    name = "pgqueue"

    def __init__(self, *, listen: bool = True, lease: float = 30) -> None:
        self.listen, self.lease = listen, lease

    def worker(self, *, threads: int = THREADS) -> subprocess.Popen[bytes]:
        command = [
            sys.executable, "manage.py", "pgqueue_worker", "--queues", QUEUE,
            "--concurrency", str(threads), "--lease", str(self.lease),
            *([] if self.listen else ["--no-listen"]),
        ]  # fmt: skip
        return _spawn(command, _ENV)

    def reset(self) -> None:
        Job.objects.filter(queue=QUEUE).delete()

    def fill(self, jobs: int) -> None:
        for start in range(0, jobs, 5000):
            Job.objects.bulk_create(
                Job(queue=QUEUE, task=bench_noop.name, max_attempts=1)
                for _ in range(start, min(start + 5000, jobs))
            )
        notify(QUEUE)

    def remaining(self) -> int:
        return Job.objects.filter(queue=QUEUE, status__in=_UNFINISHED).count()

    def send_noop(self) -> None:
        bench_noop.enqueue()

    def send_stamp(self) -> None:
        bench_stamp.enqueue(time.time())

    def latencies(self) -> list[float]:
        return list(Job.objects.filter(task=bench_stamp.name).values_list("result", flat=True))

    def send_slow(self, seconds: float) -> None:
        self._slow = bench_slow.enqueue(seconds)

    def starts(self) -> list[float]:
        """Start times of the slow job's attempts (only the latest is stored)."""
        job = Job.objects.get(pk=self._slow.pk)
        return [job.started_at.timestamp()] * job.attempts if job.started_at else []

    def now(self) -> float:
        return db_now().timestamp()  # started_at uses the database clock

    def done_with_thread(self) -> None:
        connection.close()


class _Celery:
    name = "celery"

    def __init__(self, *, visibility_timeout: float | None = None) -> None:
        self.env = dict(_ENV)
        if visibility_timeout is not None:
            self.env["BENCH_VISIBILITY_TIMEOUT"] = str(visibility_timeout)

    def worker(self, *, threads: int = THREADS) -> subprocess.Popen[bytes]:
        command = [
            sys.executable, "-m", "celery", "-A", "bench.celery_app", "worker",
            "--pool", "threads", "--concurrency", str(threads), "--loglevel", "WARNING",
            "--without-gossip", "--without-mingle", "--without-heartbeat",
            "--hostname", f"bench-{uuid.uuid4().hex[:6]}@%h",
        ]  # fmt: skip
        return _spawn(command, self.env)

    def reset(self) -> None:
        _redis.delete(QUEUE, "unacked", "unacked_index", "bench:latency", "bench:started")

    def fill(self, jobs: int) -> None:
        with celery_app.app.producer_or_acquire() as producer:
            for _ in range(jobs):
                celery_app.noop.apply_async(producer=producer)

    def remaining(self) -> int:
        # kombu moves a delivered message to "unacked" until it's acked (after the task).
        return _redis.llen(QUEUE) + _redis.hlen("unacked")

    def send_noop(self) -> None:
        celery_app.noop.delay()

    def send_stamp(self) -> None:
        celery_app.stamp.delay(time.time())

    def latencies(self) -> list[float]:
        return [float(x) for x in _redis.lrange("bench:latency", 0, -1)]

    def send_slow(self, seconds: float) -> None:
        celery_app.slow.delay(seconds)

    def starts(self) -> list[float]:
        return [float(x) for x in _redis.lrange("bench:started", 0, -1)]

    def now(self) -> float:
        return time.time()

    def done_with_thread(self) -> None:
        pass


type Queue = _PGQueue | _Celery


def _spawn(command: list[str], env: dict[str, str]) -> subprocess.Popen[bytes]:
    return subprocess.Popen(command, cwd=ROOT, env=env, stdout=_log, stderr=_log)  # noqa: S603


@contextmanager
def _workers(q: Queue, count: int, *, threads: int = THREADS) -> Iterator[list[Any]]:
    procs = [q.worker(threads=threads) for _ in range(count)]
    try:
        yield procs
    finally:
        for proc in procs:
            proc.terminate()
        for proc in procs:
            try:
                proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


def _wait_until(done: Callable[[], bool], *, timeout: float, step: float = 0.02) -> bool:
    deadline = time.monotonic() + timeout
    while not done():
        if time.monotonic() > deadline:
            return False
        time.sleep(step)
    return True


def _warm_up(q: Queue) -> None:
    """Waits until the workers are up and have run a job."""
    q.send_noop()
    if not _wait_until(lambda: q.remaining() == 0, timeout=60):
        raise RuntimeError(f"{q.name} workers never started; see {_log.name}")
    q.reset()


# --- the measures ------------------------------------------------------------------------


def enqueue(jobs: int = 10_000) -> list[dict[str, Any]]:
    rows = []
    for q in (_PGQueue(), _Celery()):
        for producers in (1, 8):
            q.reset()
            q.send_noop()  # opens the connection outside the timing
            per = jobs // producers
            barrier = threading.Barrier(producers + 1)

            def produce(q: Queue = q, per: int = per, barrier: threading.Barrier = barrier) -> None:
                try:
                    barrier.wait()
                    for _ in range(per):
                        q.send_noop()
                finally:
                    q.done_with_thread()

            threads = [threading.Thread(target=produce) for _ in range(producers)]
            for t in threads:
                t.start()
            barrier.wait()
            started = time.monotonic()
            for t in threads:
                t.join()
            rate = per * producers / (time.monotonic() - started)
            rows.append({"queue": q.name, "producers": producers, "jobs/s": round(rate)})
            print(rows[-1], flush=True)
            q.reset()
    return rows


def throughput(jobs: int = 20_000) -> list[dict[str, Any]]:
    rows = []
    for q in (_PGQueue(), _Celery()):
        for workers in (1, 4, 8):
            q.reset()
            q.fill(jobs)
            with _workers(q, workers):
                first: list[float] = []

                def drained(q: Queue = q, first: list[float] = first) -> bool:
                    left = q.remaining()
                    if not first and left < jobs:
                        first.append(time.monotonic())
                    return left == 0

                if not _wait_until(drained, timeout=600):
                    raise RuntimeError(f"{q.name} didn't drain")
                seconds = time.monotonic() - first[0]
            rows.append(
                {
                    "queue": q.name,
                    "workers x threads": f"{workers} x {THREADS}",
                    "jobs/s": round(jobs / seconds),
                }
            )
            print(rows[-1], flush=True)
            q.reset()
    return rows


def latency(jobs: int = 500) -> list[dict[str, Any]]:
    rows = []
    for label, q in (
        ("pgqueue, LISTEN/NOTIFY", _PGQueue()),
        ("pgqueue, polling every 1 s", _PGQueue(listen=False)),
        ("celery", _Celery()),
    ):
        q.reset()
        with _workers(q, 1):
            _warm_up(q)
            for _ in range(jobs):
                q.send_stamp()
                time.sleep(random.uniform(0.01, 0.03))  # noqa: S311 - arrival jitter
            _wait_until(lambda q=q: q.remaining() == 0, timeout=60)
        ms = sorted(x * 1000 for x in q.latencies())
        cuts = statistics.quantiles(ms, n=100)
        rows.append(
            {
                "queue": label,
                "jobs": len(ms),
                "p50 ms": round(cuts[49], 1),
                "p99 ms": round(cuts[98], 1),
                "max ms": round(ms[-1], 1),
            }
        )
        print(rows[-1], flush=True)
        q.reset()
    return rows


def recovery(cap: float = 120) -> list[dict[str, Any]]:
    rows = []
    for label, q in (
        ("pgqueue, lease 30 s (default)", _PGQueue(lease=30)),
        ("pgqueue, lease 5 s", _PGQueue(lease=5)),
        ("celery acks_late, visibility 3600 s (default)", _Celery()),
        ("celery acks_late, visibility 30 s", _Celery(visibility_timeout=30)),
    ):
        rows.append({"queue": label, **_crash(q, cap=cap), **_long_job(q)})
        print(rows[-1], flush=True)
    return rows


def _crash(q: Queue, *, cap: float) -> dict[str, Any]:
    """Kills a worker mid-job and times how long the job waits to run again."""
    q.reset()
    proc = q.worker(threads=1)
    try:
        _warm_up(q)
        q.send_slow(20)
        _wait_until(lambda: len(q.starts()) == 1, timeout=30)
        time.sleep(1)
        proc.kill()
        proc.wait()
        killed = q.now()
        proc = q.worker(threads=1)  # a replacement starts straight away
        if _wait_until(lambda: len(q.starts()) >= 2, timeout=cap, step=0.1):
            waited: float | str = round(q.starts()[-1] - killed, 1)
        else:
            waited = f"> {cap:.0f} (not redelivered)"
    finally:
        proc.kill()
        proc.wait()
    q.reset()
    return {"job re-run after kill -9 (s)": waited}


def _long_job(q: Queue, seconds: float = 45) -> dict[str, Any]:
    """Runs one job longer than the lease/visibility timeout on healthy workers."""
    q.reset()
    with _workers(q, 2, threads=1):
        _warm_up(q)
        q.send_slow(seconds)
        _wait_until(lambda: q.remaining() == 0, timeout=seconds * 3, step=0.5)
    starts = len(q.starts())
    q.reset()
    return {f"healthy {seconds:.0f} s job started": f"{starts}x"}


MEASURES: dict[str, Callable[[], list[dict[str, Any]]]] = {
    "enqueue": enqueue,
    "throughput": throughput,
    "latency": latency,
    "recovery": recovery,
}


def main(names: list[str]) -> None:
    global _log
    OUT.mkdir(parents=True, exist_ok=True)
    stamp = f"{timezone.now():%Y%m%d-%H%M%S}"
    _log = (OUT / f"bench-{stamp}-workers.log").open("ab")
    results = {}
    for name in names or MEASURES:
        print(f"== {name}", flush=True)
        results[name] = MEASURES[name]()
    path = OUT / f"bench-{stamp}.json"
    path.write_text(json.dumps(results, indent=2))
    print(f"Saved {path}")


if __name__ == "__main__":
    main(sys.argv[1:])
