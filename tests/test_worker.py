"""The worker end to end against Postgres: running jobs, retries, dead letters,
heartbeats, crash recovery, graceful shutdown, NOTIFY wake-ups, priorities,
queue selection, the built-in scheduler, dropped connections and the health file."""

import datetime as dt
import os
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path

import pytest
from django.db import connection
from django.utils import timezone

from example.shop.models import Invoice, Order
from example.shop.tasks import (
    add,
    add_later,
    always_fails,
    hangs,
    send_invoice,
    sleep_for,
    which_attempt,
)
from pgqueue import dequeue
from pgqueue.api import current_job
from pgqueue.models import Job, Schedule
from pgqueue.worker import Worker, WorkerConfig

pytestmark = pytest.mark.django_db(transaction=True)  # worker threads need committed rows
Status = Job.Status
FAST = WorkerConfig(
    queues=("default", "emails"),
    concurrency=4,
    lease=dt.timedelta(seconds=2),
    poll_interval=0.05,
    reap_interval=0.1,
    shutdown_timeout=5,
)


@contextmanager
def running(config: WorkerConfig = FAST) -> Iterator[Worker]:
    worker = Worker(config)
    thread = threading.Thread(target=worker.run)
    thread.start()
    try:
        yield worker
    finally:
        worker.stop()
        thread.join(timeout=15)
        assert not thread.is_alive(), "worker didn't stop"


def wait_until(condition: Callable[[], bool], timeout: float = 10) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "timed out waiting"
        time.sleep(0.05)


def statuses() -> list[str]:
    return list(Job.objects.order_by("pk").values_list("status", flat=True))


@pytest.fixture
def no_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(dequeue, "retry_delay", lambda attempt: dt.timedelta(0))


def test_runs_jobs_and_stores_results() -> None:
    order = Order.objects.create(email="a@b.co", total_cents=990)
    jobs = [add.enqueue(i, i) for i in range(20)] + [send_invoice.enqueue(order_id=order.pk)]

    with running():
        wait_until(lambda: set(statuses()) == {Status.SUCCEEDED})

    results = {j.pk: j.result for j in Job.objects.all()}
    assert [results[j.pk] for j in jobs[:20]] == [i + i for i in range(20)]
    assert Invoice.objects.filter(order=order).count() == 1


def test_runs_async_tasks() -> None:
    job = add_later.enqueue(2, 3)

    with running():
        wait_until(lambda: statuses() == [Status.SUCCEEDED])

    job.refresh_from_db()
    assert job.result == 5


def test_failing_job_retries_then_goes_dead(no_backoff: None) -> None:
    always_fails.enqueue("card declined")  # retries=2

    with running():
        wait_until(lambda: statuses() == [Status.DEAD])

    job = Job.objects.get()
    assert job.attempts == 3
    assert "RuntimeError: card declined" in job.last_error


def test_unknown_task_and_bad_results_fail_cleanly(no_backoff: None) -> None:
    Job.objects.create(task="gone.tasks.removed", max_attempts=1)

    with running():
        wait_until(lambda: statuses() == [Status.DEAD])

    assert "UnknownTask" in Job.objects.get().last_error


def test_heartbeats_keep_long_jobs_alive() -> None:
    sleep_for.enqueue(3.0)  # longer than the 2 s lease

    with running():
        wait_until(lambda: statuses() == [Status.SUCCEEDED])

    assert Job.objects.get().attempts == 1  # never reaped and retried


def test_jobs_of_a_crashed_worker_are_retried() -> None:
    add.enqueue(2, 3)
    # A worker claims the job and then dies: no heartbeat, never finishes.
    (orphan,) = dequeue.claim("crashed", queues=["default"], limit=1, lease=dt.timedelta(seconds=1))

    with running():
        wait_until(lambda: statuses() == [Status.SUCCEEDED])

    job = Job.objects.get()
    assert (job.attempts, job.result) == (2, 5)
    assert dequeue.complete(orphan, 999) is False  # the dead worker can't overwrite it


def test_graceful_shutdown_finishes_running_jobs() -> None:
    sleep_for.enqueue(1.0)

    with running():
        wait_until(lambda: statuses() == [Status.RUNNING])
    # running() has called stop() and waited: the job finished instead of being dropped.

    assert statuses() == [Status.SUCCEEDED]


def test_shutdown_timeout_releases_unfinished_jobs() -> None:
    sleep_for.enqueue(3.0)
    impatient = WorkerConfig(**{**FAST.__dict__, "shutdown_timeout": 0.3})

    with running(impatient):
        wait_until(lambda: statuses() == [Status.RUNNING])

    job = Job.objects.get()
    assert (job.status, job.attempts, job.lease_owner) == (Status.QUEUED, 0, None)
    time.sleep(3)  # the abandoned thread finishes, and fencing discards its result
    job.refresh_from_db()
    assert (job.status, job.result) == (Status.QUEUED, None)


def test_scheduled_jobs_wait_for_their_time() -> None:
    soon = timezone.now() + dt.timedelta(seconds=1)
    add.using(run_at=soon).enqueue(1, 1)

    with running():
        time.sleep(0.5)
        assert statuses() == [Status.QUEUED]
        wait_until(lambda: statuses() == [Status.SUCCEEDED])

    assert Job.objects.get().started_at >= soon


def test_notify_wakes_an_idle_worker_immediately() -> None:
    slow_poll = WorkerConfig(**{**FAST.__dict__, "poll_interval": 30, "reap_interval": 30})

    with running(slow_poll):
        time.sleep(0.5)  # idle, and asleep until the next poll in 30 s
        job = add.enqueue(1, 1)
        wait_until(lambda: statuses() == [Status.SUCCEEDED], timeout=2)

    job.refresh_from_db()
    assert job.started_at - job.created_at < dt.timedelta(seconds=1)


def test_without_listen_the_worker_waits_for_its_poll() -> None:
    no_listen = WorkerConfig(**{**FAST.__dict__, "poll_interval": 30, "listen": False})

    with running(no_listen):
        time.sleep(0.5)
        add.enqueue(1, 1)
        time.sleep(1)
        assert statuses() == [Status.QUEUED]


def test_higher_priority_jobs_overtake_waiting_ones() -> None:
    one_at_a_time = WorkerConfig(**{**FAST.__dict__, "concurrency": 1})
    sleep_for.enqueue(0.5)

    with running(one_at_a_time):
        wait_until(lambda: statuses()[0] == Status.RUNNING)
        low = [add.enqueue(i, i) for i in range(3)]
        high = add.using(priority=50).enqueue(9, 9)
        wait_until(lambda: set(statuses()) == {Status.SUCCEEDED})

    started = dict(Job.objects.values_list("pk", "started_at"))
    assert all(started[high.pk] < started[j.pk] for j in low)


def test_a_worker_only_takes_jobs_from_its_queues() -> None:
    emails_only = WorkerConfig(**{**FAST.__dict__, "queues": ("emails",)})
    order = Order.objects.create(email="a@b.co", total_cents=1)
    other = add.enqueue(1, 1)  # queue "default"
    send_invoice.enqueue(order_id=order.pk)  # queue "emails"

    with running(emails_only):
        wait_until(lambda: Invoice.objects.exists())
        time.sleep(0.3)

    assert Job.objects.get(pk=other.pk).status == Status.QUEUED


def test_worker_with_scheduler_fires_recurring_jobs() -> None:
    schedule = Schedule.objects.create(name="sums", cron="* * * * *", task=add.name, args=[1, 2])
    Schedule.objects.filter(pk=schedule.pk).update(
        created_at=timezone.now() - dt.timedelta(minutes=2)
    )
    with_scheduler = WorkerConfig(**{**FAST.__dict__, "run_scheduler": True})

    with running(with_scheduler):
        wait_until(lambda: statuses() == [Status.SUCCEEDED])

    assert Job.objects.get().result == 3


def test_survives_dropped_database_connections() -> None:
    def kill_other_connections() -> None:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
                " WHERE datname = current_database() AND pid <> pg_backend_pid()"
            )

    config = replace(FAST, concurrency=1, lease=dt.timedelta(seconds=3))
    with running(config):
        sleep_for.enqueue(1.5)  # long enough for a heartbeat, so every thread has a connection
        wait_until(lambda: statuses() == [Status.SUCCEEDED])

        kill_other_connections()  # e.g. Postgres restarted
        slow = sleep_for.enqueue(4)  # outlives its lease unless the heartbeat recovers
        wait_until(lambda: Job.objects.get(pk=slow.pk).status == Status.SUCCEEDED)

    assert Job.objects.get(pk=slow.pk).attempts == 1


def test_tasks_can_read_their_job() -> None:
    which_attempt.enqueue()

    with running():
        wait_until(lambda: statuses() == [Status.SUCCEEDED])

    assert Job.objects.get().result == 1
    with pytest.raises(LookupError):
        current_job()  # not inside a task


def test_keeps_its_health_file_fresh(tmp_path: Path) -> None:
    health = tmp_path / "alive"

    with running(replace(FAST, health_file=health)):
        wait_until(health.exists)
        os.utime(health, (0, 0))  # pretend the last loop was long ago
        wait_until(lambda: time.time() - health.stat().st_mtime < 5)  # the next loop refreshes it


def test_a_job_past_its_timeout_fails_and_its_late_result_is_discarded() -> None:
    hangs.enqueue(2)  # timeout 0.3 s, retries=0

    with running():
        started = time.monotonic()
        wait_until(lambda: statuses() == [Status.DEAD])
        assert time.monotonic() - started < 1.5, "failed by the timeout, not by finishing"
        assert "TimeoutError" in Job.objects.get().last_error
        time.sleep(2)  # the stuck thread returns and tries to record its result

    job = Job.objects.get()
    assert (job.status, job.result) == (Status.DEAD, None)


def test_a_stuck_thread_lets_the_health_file_go_stale(tmp_path: Path) -> None:
    health = tmp_path / "alive"

    with running(replace(FAST, health_file=health)):
        wait_until(health.exists)
        hangs.enqueue(1.5)
        wait_until(lambda: statuses() == [Status.DEAD])
        os.utime(health, (0, 0))
        time.sleep(0.3)
        assert health.stat().st_mtime == 0, "touched while a thread is stuck"
        wait_until(lambda: time.time() - health.stat().st_mtime < 5)  # fresh once it returns


def test_a_worker_whose_every_thread_is_stuck_stops_itself() -> None:
    worker = Worker(replace(FAST, concurrency=1))
    thread = threading.Thread(target=worker.run)
    thread.start()
    hangs.enqueue(1.5)

    thread.join(timeout=10)

    assert not thread.is_alive()
    assert worker.all_stuck
    assert statuses() == [Status.DEAD]
