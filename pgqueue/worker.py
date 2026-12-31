"""The worker: claims jobs, runs them on threads, keeps their leases alive, shuts down cleanly.

One Worker is one process with:

- a main loop that claims as many jobs as it has free threads, reaps expired
  leases (and optionally fires recurring schedules) now and then, and sleeps
  until a thread frees up, a job is enqueued, or the poll interval passes;
- N job threads, each running one job at a time;
- a heartbeat thread that extends the leases of every running job;
- a listener thread with its own connection that LISTENs for new jobs, so an
  idle worker starts one within milliseconds. Notifications are only a hint:
  polling still finds scheduled jobs, retries, and anything a dropped listener
  connection missed.

Every thread survives a dropped database connection (a Postgres restart, an
idle timeout): it logs, reconnects and carries on. A job whose result couldn't
be recorded is retried once its lease expires.

Stopping (SIGTERM/SIGINT via the management command) stops claiming, lets
running jobs finish for up to `shutdown_timeout`, then releases whatever is
still running so another worker can pick it up straight away.

A job that outruns its task's `timeout` is failed (and retried per its
`retries`) and its lease is no longer extended. Python can't kill the thread,
so it stays stuck: the health file goes stale while any thread is, and a
worker whose every thread is stuck stops itself, so a process manager or
liveness probe restarts it.
"""

import datetime as dt
import inspect
import json
import logging
import os
import queue
import socket
import threading
import time
import traceback
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TypeVar

import psycopg
from asgiref.sync import async_to_sync
from django.db import InterfaceError, OperationalError, connection
from psycopg import sql

from pgqueue import dequeue, scheduler
from pgqueue.api import UnknownTask, get_task, running_as
from pgqueue.db import CHANNEL
from pgqueue.models import Job

logger = logging.getLogger(__name__)

# What Django raises when the connection is gone; anything else is a bug to surface.
_CONNECTION_ERRORS = (OperationalError, InterfaceError)

_T = TypeVar("_T")


@dataclass(frozen=True)
class WorkerConfig:
    """How a worker behaves.

    Attributes:
        lease: How long a claimed job stays ours without a heartbeat. A crashed
            worker's jobs are retried this long after it dies.
        poll_interval: Longest sleep between claim attempts when idle.
        shutdown_timeout: How long a stopping worker waits for running jobs.
        reap_interval: How often this worker reclaims expired leases.
        listen: Wake on NOTIFY when jobs are enqueued, instead of only polling.
        run_scheduler: Also fire recurring schedules, every `schedule_interval`.
            Safe to enable on every worker (see pgqueue.scheduler).
        health_file: Touched on every pass of the main loop, so its age shows
            whether the worker is stuck (see the pgqueue_health command).
    """

    queues: tuple[str, ...] = ("default",)
    concurrency: int = 4
    lease: dt.timedelta = dt.timedelta(seconds=30)
    poll_interval: float = 1.0
    shutdown_timeout: float = 30.0
    reap_interval: float = 5.0
    listen: bool = True
    run_scheduler: bool = False
    schedule_interval: float = 5.0
    health_file: Path | None = None

    def __post_init__(self) -> None:
        if self.concurrency < 1:
            raise ValueError("concurrency must be at least 1")
        if not self.queues:
            raise ValueError("a worker needs at least one queue")


class Worker:
    """Runs jobs until stopped.

    Attributes:
        name: Unique id written as the lease owner: host, pid and a random suffix.
        all_stuck: Set when the worker stopped itself because every thread was
            stuck in a timed-out job; the process should exit non-zero.
    """

    def __init__(self, config: WorkerConfig, *, name: str | None = None) -> None:
        self.config = config
        self.name = name or f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:6]}"
        self.all_stuck = False
        self._inflight: dict[int, Job] = {}
        self._deadlines: dict[int, float] = {}  # job id -> time.monotonic() it must end by
        self._stuck: set[int] = set()  # timed out, but its thread is still running it
        self._lock = threading.Lock()
        self._jobs: queue.Queue[Job | None] = queue.Queue()
        self._wake = threading.Event()  # a thread freed up, a job arrived, or we're stopping
        self._stopping = threading.Event()
        self._heartbeat_stop = threading.Event()

    def stop(self) -> None:
        """Asks the worker to finish; safe to call from a signal handler or another thread."""
        self._stopping.set()
        self._wake.set()

    def run(self) -> None:
        """Runs until stop() is called, then shuts down gracefully."""
        cfg = self.config
        slots = [
            threading.Thread(target=self._slot, name=f"pgqueue-job-{i}", daemon=True)
            for i in range(cfg.concurrency)
        ]
        heartbeat = threading.Thread(target=self._heartbeat, name="pgqueue-heartbeat", daemon=True)
        helpers = [heartbeat]
        if cfg.listen:
            helpers.append(
                threading.Thread(target=self._listen, name="pgqueue-listen", daemon=True)
            )
        for thread in [*slots, *helpers]:
            thread.start()
        logger.info(
            "worker %s started: queues=%s concurrency=%s", self.name, cfg.queues, cfg.concurrency
        )
        try:
            self._loop()
        finally:
            self._shutdown(slots, helpers)
            connection.close()
            logger.info("worker %s stopped", self.name)

    def _loop(self) -> None:
        cfg = self.config
        last_reap = last_schedule = 0.0
        while not self._stopping.is_set():
            # Clear before claiming, not after waiting: a wake-up that arrives while
            # we claim must cut the next wait short rather than be lost.
            self._wake.clear()
            with self._lock:
                stuck = len(self._stuck)
            if cfg.health_file is not None and not stuck:
                cfg.health_file.touch()  # before any query: a database outage isn't a hang
            if stuck >= cfg.concurrency:
                logger.error("worker %s: every thread is stuck in a timed-out job", self.name)
                self.all_stuck = True
                self.stop()
                break
            try:
                self._fail_overdue()
                if time.monotonic() - last_reap >= cfg.reap_interval:
                    dequeue.reap()
                    last_reap = time.monotonic()
                if cfg.run_scheduler and time.monotonic() - last_schedule >= cfg.schedule_interval:
                    scheduler.fire_due()
                    last_schedule = time.monotonic()
                with self._lock:
                    free = cfg.concurrency - len(self._inflight)
                jobs = dequeue.claim(self.name, queues=cfg.queues, limit=free, lease=cfg.lease)
            except _CONNECTION_ERRORS:
                self._reconnect("main loop")
                self._stopping.wait(cfg.poll_interval)
                continue
            for job in jobs:
                with self._lock:
                    self._inflight[job.pk] = job
                self._jobs.put(job)
            if not jobs or len(jobs) == free:  # idle, or every thread busy: sleep
                self._wake.wait(cfg.poll_interval)

    def _slot(self) -> None:
        try:
            while (job := self._jobs.get()) is not None:
                try:
                    self._execute(job)
                except _CONNECTION_ERRORS:
                    self._reconnect(f"job {job.pk}")  # its lease expires and it's retried
                finally:
                    with self._lock:
                        self._inflight.pop(job.pk, None)
                        self._deadlines.pop(job.pk, None)
                        self._stuck.discard(job.pk)
                    self._wake.set()
        finally:
            connection.close()  # each thread has its own Django connection

    def _execute(self, job: Job) -> None:
        tag = f"[job {job.pk} #{job.attempts}] {job.task}"
        started = time.monotonic()
        timeout = _timeout(job)
        if timeout is not None:
            with self._lock:
                self._deadlines[job.pk] = started + timeout
        try:
            with running_as(job):
                result = _run(job)
        except Exception:
            error = traceback.format_exc()
            status = self._retrying(lambda: dequeue.fail(job, error))
            logger.warning("%s failed -> %s", tag, status or "lease lost")
            return
        if self._retrying(lambda: dequeue.complete(job, result)):
            logger.info("%s succeeded in %.2fs", tag, time.monotonic() - started)

    def _fail_overdue(self) -> None:
        """Fails jobs that outran their timeout, so they're retried without this thread."""
        now = time.monotonic()
        with self._lock:
            overdue = [
                self._inflight[pk]
                for pk, deadline in self._deadlines.items()
                if deadline <= now and pk not in self._stuck
            ]
            # Marked first: the heartbeat stops extending these, so even if fail()
            # below doesn't get through, the lease expires and the reaper retries it.
            self._stuck.update(job.pk for job in overdue)
        for job in overdue:
            error = f"TimeoutError: job ran longer than its {_timeout(job)}s timeout"
            status = dequeue.fail(job, error)
            logger.error(
                "[job %s #%s] %s timed out -> %s; its thread is stuck until the task returns",
                job.pk,
                job.attempts,
                job.task,
                status or "lease lost",
            )

    def _heartbeat(self) -> None:
        interval = self.config.lease.total_seconds() / 3
        try:
            while not self._heartbeat_stop.wait(interval):
                with self._lock:
                    ids = [pk for pk in self._inflight if pk not in self._stuck]
                try:
                    held = dequeue.extend(self.name, ids, lease=self.config.lease)
                except _CONNECTION_ERRORS:
                    self._reconnect("heartbeat")  # the next beat is still inside the lease
                    continue
                with self._lock:
                    # Jobs that finished since the snapshot aren't lost, just done.
                    lost = (set(ids) - held) & self._inflight.keys()
                if lost:
                    # Too slow to heartbeat, so another worker may have taken these over.
                    # Their results will be rejected by fencing when they finish.
                    logger.warning("worker %s lost leases on jobs %s", self.name, sorted(lost))
        finally:
            connection.close()

    def _listen(self) -> None:
        listen = sql.SQL("LISTEN {}").format(sql.Identifier(CHANNEL))
        while not self._stopping.is_set():
            try:
                params = connection.get_connection_params()
                with psycopg.connect(**params, autocommit=True) as conn:
                    conn.execute(listen)
                    self._wake.set()  # catch anything enqueued while we weren't listening
                    while not self._stopping.is_set():
                        for note in conn.notifies(timeout=1.0):
                            if note.payload in self.config.queues:
                                self._wake.set()
            except psycopg.Error:
                logger.exception(
                    "worker %s: listener connection failed; polling meanwhile", self.name
                )
                self._stopping.wait(5)

    def _reconnect(self, where: str) -> None:
        logger.exception("worker %s: database connection lost in %s", self.name, where)
        connection.close()  # this thread's next query opens a fresh one

    def _retrying(self, call: Callable[[], _T], *, attempts: int = 3) -> _T:
        """Runs `call`, reconnecting and retrying when the connection drops.

        Safe because every finishing write is conditional: repeating one that
        did commit before the connection died changes nothing.
        """
        for attempt in range(1, attempts):
            try:
                return call()
            except _CONNECTION_ERRORS:
                self._reconnect("finishing a job")
                self._stopping.wait(attempt)
        return call()

    def _shutdown(self, slots: list[threading.Thread], helpers: list[threading.Thread]) -> None:
        deadline = time.monotonic() + self.config.shutdown_timeout
        while time.monotonic() < deadline:
            with self._lock:
                if not self._inflight:
                    break
            self._wake.wait(0.1)
            self._wake.clear()
        with self._lock:
            unfinished = list(self._inflight.values())
        for job in unfinished:
            # Still running: give it back now rather than waiting for the lease to
            # expire. If its thread finishes later, fencing discards that result.
            try:
                if dequeue.release(job):
                    logger.warning("[job %s] released on shutdown", job.pk)
            except _CONNECTION_ERRORS:
                self._reconnect(f"releasing job {job.pk}")  # its lease will expire instead
        self._heartbeat_stop.set()
        for _ in slots:
            self._jobs.put(None)
        for thread in [*slots, *helpers]:
            thread.join(timeout=1.5)  # the listener checks for stop every second


def _timeout(job: Job) -> float | None:
    try:
        return get_task(job.task).timeout
    except UnknownTask:
        return None  # a django.tasks job, or one _run will fail as unknown


def _run(job: Job) -> Any:
    """Calls the job's function and checks the result can be stored."""
    try:
        func = get_task(job.task).func
    except UnknownTask:
        func = _django_callable(job)  # a job enqueued through django.tasks, or UnknownTask
    if inspect.iscoroutinefunction(func):
        func = async_to_sync(func)  # @task works on `async def` too
    result = func(*job.args, **job.kwargs)
    try:
        json.dumps(result)
    except TypeError as exc:
        raise TypeError(f"task returned a value that isn't JSON-serialisable: {exc}") from exc
    return result


def _django_callable(job: Job) -> Callable[..., Any]:
    try:
        # Imported here: pgqueue.backend needs django.tasks, which is Django 6.0+.
        from pgqueue.backend import django_callable
    except ImportError:
        raise UnknownTask(job.task) from None
    return django_callable(job)
