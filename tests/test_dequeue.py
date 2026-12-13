"""Day 3 and 5: claiming with SKIP LOCKED, fencing, leases and the reaper."""

import datetime as dt
import threading
from collections import Counter

import pytest
from django.db import connection
from django.utils import timezone

from example.shop.tasks import add, always_fails
from pgqueue import dequeue
from pgqueue.backoff import retry_delay
from pgqueue.models import Job

LEASE = dt.timedelta(seconds=30)
Status = Job.Status


def claim(worker: str = "w1", limit: int = 10, queues: tuple[str, ...] = ("default",)) -> list[Job]:
    return dequeue.claim(worker, queues=queues, limit=limit, lease=LEASE)


def expire(job: Job) -> None:
    Job.objects.filter(pk=job.pk).update(lease_expires=timezone.now() - dt.timedelta(seconds=1))


@pytest.mark.django_db
def test_claims_by_priority_then_age_and_skips_future_and_other_queues() -> None:
    low = add.enqueue(1, 1)
    high = add.using(priority=50).enqueue(1, 1)
    add.using(run_at=timezone.now() + dt.timedelta(hours=1)).enqueue(1, 1)
    add.using(queue="other").enqueue(1, 1)

    jobs = claim()

    assert [j.pk for j in jobs] == [high.pk, low.pk]
    assert jobs[0].args == [1, 1]  # JSON columns come back as Python values, not strings
    assert all(j.status == Status.RUNNING and j.lease_owner == "w1" for j in jobs)
    assert all(j.attempts == 1 for j in jobs)


@pytest.mark.django_db(transaction=True)
def test_concurrent_workers_never_claim_the_same_job() -> None:
    Job.objects.bulk_create(
        Job(task=add.name, args=[i, i], run_at=timezone.now()) for i in range(1000)
    )
    claimed: list[int] = []
    lock = threading.Lock()

    def worker(name: str) -> None:
        try:
            while jobs := claim(worker=name, limit=7):
                with lock:
                    claimed.extend(j.pk for j in jobs)
        finally:
            connection.close()

    threads = [threading.Thread(target=worker, args=(f"w{i}",)) for i in range(16)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(claimed) == 1000
    assert max(Counter(claimed).values()) == 1  # every job claimed exactly once


@pytest.mark.django_db
def test_complete_and_the_fencing_token() -> None:
    add.enqueue(1, 2)
    (first,) = claim(worker="zombie")
    expire(first)
    dequeue.reap()  # the zombie's lease ran out; the job goes back to the queue
    (second,) = claim(worker="healthy")

    assert dequeue.complete(first, 3) is False  # the zombie woke up too late
    assert dequeue.complete(second, 3) is True
    job = Job.objects.get()
    assert (job.status, job.result, job.attempts, job.lease_owner) == (Status.SUCCEEDED, 3, 2, None)


@pytest.mark.django_db
def test_fail_retries_with_backoff_then_goes_dead() -> None:
    always_fails.enqueue("boom")  # retries=2, so 3 attempts in all
    for attempt in (1, 2):
        (job,) = claim()
        assert dequeue.fail(job, "boom") == Status.QUEUED
        job.refresh_from_db()
        assert job.run_at > timezone.now() + retry_delay(attempt, jitter=0) * 0.7
        Job.objects.filter(pk=job.pk).update(run_at=timezone.now())  # skip the wait

    (job,) = claim()
    assert dequeue.fail(job, "boom") == Status.DEAD
    job.refresh_from_db()
    assert (job.status, job.attempts, job.last_error) == (Status.DEAD, 3, "boom")
    assert job.finished_at is not None


@pytest.mark.django_db
def test_release_does_not_use_up_an_attempt() -> None:
    add.enqueue(1, 1)
    (job,) = claim()

    assert dequeue.release(job)

    job.refresh_from_db()
    assert (job.status, job.attempts, job.lease_owner) == (Status.QUEUED, 0, None)


@pytest.mark.django_db
def test_heartbeat_extends_only_leases_still_held() -> None:
    add.enqueue(1, 1)
    add.enqueue(2, 2)
    a, b = claim()
    expire(b)
    dequeue.reap()
    claim(worker="w2")  # b now belongs to someone else

    held = dequeue.extend("w1", [a.pk, b.pk], lease=LEASE)

    assert held == {a.pk}


@pytest.mark.django_db
def test_reaper_requeues_expired_leases_and_kills_exhausted_jobs() -> None:
    add.enqueue(1, 1)
    always_fails.enqueue("x")
    healthy, exhausted = claim(limit=1), claim(limit=1)
    Job.objects.filter(pk=exhausted[0].pk).update(attempts=3)  # its last attempt
    expire(exhausted[0])

    assert dequeue.reap() == (0, 1)
    assert Job.objects.get(pk=healthy[0].pk).status == Status.RUNNING  # lease still valid
    assert Job.objects.get(pk=exhausted[0].pk).status == Status.DEAD

    expire(healthy[0])
    assert dequeue.reap() == (1, 0)
    assert Job.objects.get(pk=healthy[0].pk).status == Status.QUEUED


def test_retry_delay_doubles_caps_and_jitters() -> None:
    fixed = {"jitter": 0}
    assert [retry_delay(n, **fixed).total_seconds() for n in (1, 2, 3)] == [2, 4, 8]
    assert retry_delay(30, **fixed) == dt.timedelta(hours=1)
    assert retry_delay(1, rand=lambda: 0.0) == dt.timedelta(seconds=1.5)
    assert retry_delay(1, rand=lambda: 0.999999) < dt.timedelta(seconds=2.5)


@pytest.mark.django_db
def test_claim_reads_the_ready_index_however_long_the_queue() -> None:
    # Regression: `queue = ANY(...)` made every claim sort all ready jobs.
    Job.objects.bulk_create(Job(task="t", queue=f"q{n % 2}") for n in range(20_000))
    with connection.cursor() as cursor:
        cursor.execute("ANALYZE pgqueue_job")
        cursor.execute(
            "EXPLAIN " + dequeue._CLAIM_SQL,
            {"worker": "w", "lease": LEASE, "queues": ["q0", "q1"], "limit": 4},
        )
        plan = "\n".join(row[0] for row in cursor.fetchall())

    assert "Index Scan using pgqueue_ready" in plan
    assert "Seq Scan on pgqueue_job" not in plan
