"""Claiming, finishing and reclaiming jobs. Every function is one atomic statement.

How the guarantees fit together:

- claim():   FOR UPDATE SKIP LOCKED, so concurrent workers never claim the same
             row and never wait on each other.
- complete() / fail() / release(): only succeed if the caller still holds the
             lease *for the attempt it claimed* (fencing). A worker that froze,
             lost its lease and woke up later finds zero rows to update, so it
             can't overwrite the newer attempt.
- extend():  the worker's heartbeat; keeps leases alive while jobs run.
- reap():    returns jobs whose lease ran out (their worker died) to the queue,
             or marks them dead when they're out of attempts.
- retry() / cancel(): what a human does from the admin to dead or queued jobs.

Together: at-least-once execution, and a job is never lost.

All times come from the database clock (see pgqueue.db.DbNow).
"""

import datetime as dt
import logging
from collections.abc import Sequence
from typing import Any

from django.db import IntegrityError, transaction
from django.db.models import DateTimeField, ExpressionWrapper, F
from django.utils import timezone

from pgqueue.backoff import retry_delay
from pgqueue.db import DbNow, notify
from pgqueue.models import Job

logger = logging.getLogger(__name__)
Status = Job.Status


_CLAIM_SQL = """
UPDATE pgqueue_job
SET status = 'running', attempts = attempts + 1, started_at = clock_timestamp(),
    lease_owner = %(worker)s, lease_expires = clock_timestamp() + %(lease)s
WHERE id IN (
    SELECT j.id FROM unnest(%(queues)s::text[]) AS q(name)
    CROSS JOIN LATERAL (
        SELECT id, priority, run_at FROM pgqueue_job
        WHERE status = 'queued' AND queue = q.name AND run_at <= clock_timestamp()
        ORDER BY priority DESC, run_at, id
        LIMIT %(limit)s
        FOR UPDATE SKIP LOCKED
    ) AS j
    ORDER BY j.priority DESC, j.run_at, j.id
    LIMIT %(limit)s
)
RETURNING *
"""
# One index scan per queue, then the best `limit` across them. `queue = ANY(...)`
# would be simpler, but Postgres can't read the pgqueue_ready index in order for
# an ANY, so it sorted every ready job on each claim: 641 ms with 100k queued
# (found by the chaos test), against under 1 ms this way. Rows a queue's scan
# locks but the outer LIMIT drops are unlocked when the statement commits.


def claim(worker: str, *, queues: Sequence[str], limit: int, lease: dt.timedelta) -> list[Job]:
    """Claims up to `limit` ready jobs for `worker`, highest priority first.

    Returns:
        The claimed jobs, now RUNNING with a lease; possibly empty.
    """
    if limit <= 0:
        return []
    params = {"worker": worker, "lease": lease, "queues": list(queues), "limit": limit}
    # .raw() rather than a bare cursor so Django converts columns (JSON args) properly.
    jobs = list(Job.objects.raw(_CLAIM_SQL, params))
    return sorted(jobs, key=lambda j: (-j.priority, j.run_at, j.pk))


def complete(job: Job, result: Any) -> bool:
    """Marks a claimed job succeeded.

    Returns:
        False if the lease was lost (the job was reclaimed); the result is
        discarded because a newer attempt owns the job now.
    """
    return _finish(
        job,
        status=Status.SUCCEEDED,
        result=result,
        finished_at=timezone.now(),
        last_error="",
    )


def fail(job: Job, error: str) -> Status | None:
    """Records a failed attempt: requeues with backoff, or marks dead if out of attempts.

    Returns:
        The job's new status, or None if the lease was lost.
    """
    if job.attempts >= job.max_attempts:
        done = _finish(job, status=Status.DEAD, last_error=error, finished_at=timezone.now())
        return Status.DEAD if done else None
    run_at = _db_now_plus(retry_delay(job.attempts))
    done = _finish(job, status=Status.QUEUED, last_error=error, run_at=run_at)
    return Status.QUEUED if done else None


def release(job: Job) -> bool:
    """Puts an unfinished job back in the queue without using up an attempt.

    For graceful shutdown: the worker is stopping, the job didn't fail.
    """
    return _finish(job, status=Status.QUEUED, attempts=F("attempts") - 1, run_at=DbNow())


def extend(worker: str, job_ids: Sequence[int], *, lease: dt.timedelta) -> set[int]:
    """Extends the leases `worker` holds on `job_ids`.

    Returns:
        The ids still held; any missing id was reclaimed and must not be finished.
    """
    if not job_ids:
        return set()
    held = Job.objects.filter(pk__in=job_ids, status=Status.RUNNING, lease_owner=worker)
    held.update(lease_expires=_db_now_plus(lease))
    return set(held.values_list("pk", flat=True))


def reap() -> tuple[int, int]:
    """Reclaims jobs whose lease expired: their worker died or froze.

    Safe to run from every worker at once; each row is updated by one of them.

    Returns:
        (jobs requeued, jobs marked dead).
    """
    expired = Job.objects.filter(status=Status.RUNNING, lease_expires__lt=DbNow())
    cleared = {"lease_owner": None, "lease_expires": None, "last_error": "lease expired"}
    dead = expired.filter(attempts__gte=F("max_attempts")).update(
        status=Status.DEAD, finished_at=DbNow(), **cleared
    )
    requeued = expired.update(status=Status.QUEUED, run_at=DbNow(), **cleared)
    if requeued or dead:
        logger.warning("reaped expired leases: %s requeued, %s dead", requeued, dead)
    return requeued, dead


def retry(job_ids: Sequence[int]) -> int:
    """Requeues dead or cancelled jobs, giving each a fresh set of attempts.

    `attempts` keeps counting up rather than resetting, because it's the fencing
    token: a reset could let an old zombie attempt match a new one.

    Returns:
        How many jobs were requeued. A job is skipped if its idempotency key has
        been taken by a newer live job in the meantime.
    """
    retried = 0
    candidates = Job.objects.filter(pk__in=job_ids, status__in=[Status.DEAD, Status.CANCELLED])
    for pk, queue in candidates.values_list("pk", "queue"):
        try:
            with transaction.atomic():  # savepoint per job, so one key clash skips just that job
                retried += Job.objects.filter(
                    pk=pk, status__in=[Status.DEAD, Status.CANCELLED]
                ).update(
                    status=Status.QUEUED,
                    max_attempts=F("attempts") + F("max_attempts"),
                    run_at=DbNow(),
                    finished_at=None,
                )
        except IntegrityError:
            logger.warning("[job %s] not retried: a live job already has its key", pk)
            continue
        notify(queue)
    return retried


def cancel(job_ids: Sequence[int]) -> int:
    """Cancels queued or dead jobs. Running jobs can't be cancelled.

    Returns:
        How many jobs were cancelled.
    """
    return Job.objects.filter(pk__in=job_ids, status__in=[Status.QUEUED, Status.DEAD]).update(
        status=Status.CANCELLED, finished_at=DbNow()
    )


def _finish(job: Job, **changes: Any) -> bool:
    """Applies `changes` only if `job`'s claimed attempt still holds the lease."""
    updated = Job.objects.filter(
        pk=job.pk, status=Status.RUNNING, lease_owner=job.lease_owner, attempts=job.attempts
    ).update(lease_owner=None, lease_expires=None, **changes)
    if not updated:
        logger.warning("[job %s #%s] lease lost; result discarded", job.pk, job.attempts)
    return bool(updated)


def _db_now_plus(delta: dt.timedelta) -> ExpressionWrapper:
    return ExpressionWrapper(DbNow() + delta, output_field=DateTimeField())
