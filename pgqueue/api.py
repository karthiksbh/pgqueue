"""The public API: the @task decorator and enqueueing.

    @task(queue="emails", retries=5)
    def send_invoice(order_id: int) -> None: ...

    send_invoice.enqueue(order_id=42)
    send_invoice.using(run_at=tomorrow, key="invoice-42").enqueue(order_id=42)

Options go through .using(), as in django.tasks, so they never clash with the
task's own argument names. Enqueueing is an ordinary INSERT plus a NOTIFY: inside
transaction.atomic() the job commits or rolls back together with your data, and
idle workers are woken only once it has committed.

Inside a running task, current_job() returns its Job, e.g. to read `attempts`.
"""

import datetime as dt
import json
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, replace
from typing import Any

from django.db import IntegrityError, transaction
from django.utils import timezone

from pgqueue.db import notify
from pgqueue.models import Job

MIN_PRIORITY, MAX_PRIORITY = -100, 100

_registry: dict[str, "Task"] = {}
_current: ContextVar[Job | None] = ContextVar("pgqueue_current_job", default=None)


class UnknownTask(LookupError):
    """No @task is registered under this name (is its module imported?)."""


@dataclass(frozen=True)
class Task:
    """A function registered to run in the background, plus enqueue options.

    Attributes:
        name: Registry name, the function's dotted path.
        retries: Extra attempts after the first failure before the job goes dead.
        run_at: Earliest time to run; None means now.
        key: Idempotency key; enqueueing again while a job with this key is
            queued, running or succeeded returns that job instead.
        timeout: Seconds an attempt may run before it counts as failed and is
            retried; None means no limit. Set on the task, not per enqueue.
    """

    func: Callable[..., Any]
    name: str
    queue: str = "default"
    priority: int = 0
    retries: int = 5
    run_at: dt.datetime | None = None
    key: str | None = None
    timeout: float | None = None

    def __post_init__(self) -> None:
        if not MIN_PRIORITY <= self.priority <= MAX_PRIORITY:
            raise ValueError(f"priority must be {MIN_PRIORITY}..{MAX_PRIORITY}")
        if self.retries < 0:
            raise ValueError("retries can't be negative")
        if self.timeout is not None and self.timeout <= 0:
            raise ValueError("timeout must be positive")
        if self.run_at is not None and timezone.is_naive(self.run_at):
            raise ValueError("run_at must be timezone-aware")

    def using(
        self,
        *,
        queue: str | None = None,
        priority: int | None = None,
        run_at: dt.datetime | None = None,
        key: str | None = None,
    ) -> "Task":
        """Returns a copy of this task with different enqueue options."""
        changes = {"queue": queue, "priority": priority, "run_at": run_at, "key": key}
        return replace(self, **{k: v for k, v in changes.items() if v is not None})

    def enqueue(self, *args: Any, **kwargs: Any) -> Job:
        """Queues the task and returns its job.

        Raises:
            TypeError: The arguments aren't JSON-serialisable.
        """
        _require_json(args, kwargs)
        job = Job(
            queue=self.queue,
            task=self.name,
            args=list(args),
            kwargs=kwargs,
            priority=self.priority,
            max_attempts=self.retries + 1,
            idempotency_key=self.key,
        )
        if self.run_at is not None:
            job.run_at = self.run_at  # otherwise the database fills in its own clock
        if self.key is None:
            job.save()
        else:
            existing = _save_unless_key_taken(job, self.key)
            if existing is not None:
                return existing
        notify(self.queue)
        return job

    def call(self, *args: Any, **kwargs: Any) -> Any:
        """Runs the function right now, in this process."""
        return self.func(*args, **kwargs)


def task(
    func: Callable[..., Any] | None = None,
    *,
    queue: str = "default",
    priority: int = 0,
    retries: int = 5,
    timeout: float | None = None,
) -> Any:
    """Registers a function as a background task; usable with or without arguments.

    Python can't kill a thread, so a timed-out attempt is failed and retried
    elsewhere while its thread keeps running; see pgqueue.worker.
    """

    def register(f: Callable[..., Any]) -> Task:
        name = f"{f.__module__}.{f.__qualname__}"
        registered = Task(f, name, queue, priority, retries, timeout=timeout)
        _registry[registered.name] = registered
        return registered

    return register(func) if func is not None else register


def get_task(name: str) -> Task:
    """Returns the task registered under `name`.

    Raises:
        UnknownTask: Nothing is registered under that name.
    """
    try:
        return _registry[name]
    except KeyError:
        raise UnknownTask(name) from None


def current_job() -> Job:
    """Returns the job the calling task is running as.

    Its `attempts` is this attempt's number, starting at 1.

    Raises:
        LookupError: Not called from a task a worker is running.
    """
    job = _current.get()
    if job is None:
        raise LookupError("current_job() is only available inside a running task")
    return job


@contextmanager
def running_as(job: Job) -> Iterator[None]:
    """Makes current_job() return `job` inside the block; the worker wraps each task in it."""
    token = _current.set(job)
    try:
        yield
    finally:
        _current.reset(token)


def _save_unless_key_taken(job: Job, key: str) -> Job | None:
    """Inserts `job`, or returns the live job that already holds `key`."""
    for _ in range(3):
        try:
            # Savepoint: a duplicate key mustn't break the caller's transaction.
            with transaction.atomic():
                job.save()
            return None
        except IntegrityError:
            pass
        existing = Job.objects.filter(idempotency_key=key, status__in=Job.LIVE_STATUSES).first()
        if existing is not None:
            return existing
        # The job holding the key went dead, was cancelled or was purged between
        # our INSERT and this read, so the key is free again: try once more.
    raise IntegrityError(f"idempotency key {key!r} kept changing hands; enqueue again")


def _require_json(args: tuple[Any, ...], kwargs: dict[str, Any]) -> None:
    try:
        json.dumps([args, kwargs])
    except TypeError as exc:
        raise TypeError(f"task arguments must be JSON-serialisable: {exc}") from exc
