"""A Django Tasks backend: code written with `django.tasks` runs on PGQueue workers.

    TASKS = {
        "default": {
            "BACKEND": "pgqueue.backend.PGQueueBackend",
            "QUEUES": ["default", "emails"],
            "OPTIONS": {"RETRIES": 0},  # extra attempts after a failure
        }
    }

A thin adapter: a Django task is stored as an ordinary job named by its
function's dotted path, so it gets the same leases, fencing, NOTIFY wake-ups
and transactional enqueue as a native @task. Django's task signals
(task_enqueued, task_started, task_finished) aren't sent.

Statuses map as queued -> READY, running -> RUNNING, succeeded -> SUCCESSFUL,
and dead or cancelled -> FAILED. PGQueue doesn't record which worker ran each
attempt, so `TaskResult.worker_ids` holds one placeholder per attempt.
"""

from collections.abc import Callable
from functools import partial
from typing import Any

from django.tasks import Task as DjangoTask
from django.tasks import TaskContext, TaskResult, TaskResultStatus
from django.tasks.backends.base import BaseTaskBackend
from django.tasks.base import TaskError
from django.tasks.exceptions import TaskResultDoesNotExist
from django.utils.module_loading import import_string

from pgqueue.api import Task, UnknownTask
from pgqueue.models import Job

_STATUSES = {
    Job.Status.QUEUED: TaskResultStatus.READY,
    Job.Status.RUNNING: TaskResultStatus.RUNNING,
    Job.Status.SUCCEEDED: TaskResultStatus.SUCCESSFUL,
    Job.Status.DEAD: TaskResultStatus.FAILED,
    Job.Status.CANCELLED: TaskResultStatus.FAILED,
}


class PGQueueBackend(BaseTaskBackend):
    """Stores Django tasks as PGQueue jobs."""

    supports_defer = True
    supports_async_task = True  # the worker runs coroutines with async_to_sync
    supports_get_result = True
    supports_priority = True

    def enqueue(self, task: DjangoTask, args: Any, kwargs: Any) -> TaskResult:
        self.validate_task(task)
        job = Task(
            func=task.func,
            name=task.module_path,
            queue=task.queue_name,
            priority=task.priority,
            retries=self.options.get("RETRIES", 0),
            run_at=task.run_after,
        ).enqueue(*args, **kwargs)
        return _result(job, task, self.alias)

    def get_result(self, result_id: str) -> TaskResult:
        try:
            job = Job.objects.get(pk=int(result_id))
            task = django_task(job.task)
        except (ValueError, Job.DoesNotExist, UnknownTask):
            raise TaskResultDoesNotExist(result_id) from None
        return _result(job, task, self.alias)


def django_task(name: str) -> DjangoTask:
    """Returns the Django task defined at dotted path `name`.

    Raises:
        UnknownTask: Nothing importable there, or it isn't a Django task.
    """
    try:
        found = import_string(name)
    except ImportError:
        raise UnknownTask(name) from None
    if not isinstance(found, DjangoTask):
        raise UnknownTask(name)
    return found


def django_callable(job: Job) -> Callable[..., Any]:
    """Returns what a worker should call with the job's arguments to run its Django task.

    Raises:
        UnknownTask: The job doesn't name a Django task.
    """
    task = django_task(job.task)
    if task.takes_context:
        return partial(task.call, TaskContext(task_result=_result(job, task, task.backend)))
    return task.call


def _result(job: Job, task: DjangoTask, alias: str) -> TaskResult:
    status = _STATUSES[Job.Status(job.status)]
    errors = [_error(job.last_error)] if status == TaskResultStatus.FAILED else []
    result = TaskResult(
        task=task,
        id=str(job.pk),
        status=status,
        enqueued_at=job.created_at,
        started_at=job.started_at,
        finished_at=job.finished_at,
        last_attempted_at=job.started_at,
        args=job.args,
        kwargs=job.kwargs,
        backend=alias,
        errors=errors,
        worker_ids=["pgqueue"] * job.attempts,
    )
    object.__setattr__(result, "_return_value", job.result)  # frozen, as Django's own backends do
    return result


def _error(last_error: str) -> TaskError:
    # A traceback's last line starts with the exception's dotted path; Python
    # leaves out the module for builtins.
    lines = last_error.strip().splitlines() or ["builtins.RuntimeError"]
    path = lines[-1].split(":", 1)[0].strip()
    if not path.replace(".", "").replace("_", "").isalnum():
        path = "builtins.RuntimeError"  # e.g. "lease expired" isn't a traceback
    return TaskError(
        exception_class_path=path if "." in path else f"builtins.{path}", traceback=last_error
    )
