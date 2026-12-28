"""Day 13: tasks written with django.tasks run on PGQueue."""

import datetime as dt
import threading
import time

import pytest

pytest.importorskip("django.tasks", reason="django.tasks needs Django 6.0+")

from django.db import transaction
from django.tasks import TaskResultStatus, default_task_backend
from django.tasks.exceptions import TaskResultDoesNotExist
from django.utils import timezone

from example.shop.django_tasks import async_double, attempt_number, django_fails, multiply
from example.shop.tasks import add
from pgqueue.models import Job
from pgqueue.worker import Worker, WorkerConfig


def drain() -> None:
    """Runs a worker until no job is queued or running."""
    worker = Worker(WorkerConfig(queues=("default",), poll_interval=0.05, shutdown_timeout=5))
    thread = threading.Thread(target=worker.run)
    thread.start()
    deadline = time.monotonic() + 10
    while Job.objects.filter(status__in=[Job.Status.QUEUED, Job.Status.RUNNING]).exists():
        assert time.monotonic() < deadline, "timed out waiting"
        time.sleep(0.05)
    worker.stop()
    thread.join(timeout=15)


@pytest.mark.django_db
def test_enqueue_stores_a_job() -> None:
    later = timezone.now() + dt.timedelta(hours=1)

    result = multiply.using(run_after=later).enqueue(6, 7)

    job = Job.objects.get(pk=int(result.id))
    assert (job.task, job.args, job.priority, job.run_at) == (
        multiply.module_path,
        [6, 7],
        5,
        later,
    )
    assert job.max_attempts == 1  # Django tasks don't retry unless OPTIONS["RETRIES"] says so
    assert result.status == TaskResultStatus.READY


@pytest.mark.django_db
def test_enqueue_is_transactional() -> None:
    with pytest.raises(RuntimeError), transaction.atomic():
        multiply.enqueue(1, 2)
        raise RuntimeError("rolled back")

    assert not Job.objects.exists()


@pytest.mark.django_db(transaction=True)
def test_worker_runs_django_tasks_and_results_refresh() -> None:
    product = multiply.enqueue(6, 7)
    attempt = attempt_number.enqueue()
    doubled = async_double.enqueue(21)
    failed = django_fails.enqueue()

    drain()

    for result in (product, attempt, doubled, failed):
        result.refresh()
    assert (product.status, product.return_value) == (TaskResultStatus.SUCCESSFUL, 42)
    assert attempt.return_value == 1
    assert doubled.return_value == 42
    assert failed.status == TaskResultStatus.FAILED
    assert failed.errors[0].exception_class is ValueError
    assert "bad input" in failed.errors[0].traceback


@pytest.mark.django_db
def test_get_result_only_knows_django_tasks() -> None:
    native = add.enqueue(1, 1)

    for missing in ("nope", "999999", str(native.pk)):
        with pytest.raises(TaskResultDoesNotExist):
            default_task_backend.get_result(missing)
