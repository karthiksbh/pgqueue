"""Days 11-12: retry and cancel, purging old jobs, stats and the admin dashboard."""

import datetime as dt

import pytest
from django.contrib.auth.models import Permission, User
from django.test import Client
from django.utils import timezone

from example.shop.tasks import add, always_fails
from pgqueue import dequeue, stats
from pgqueue.models import Job
from pgqueue.tasks import purge

pytestmark = pytest.mark.django_db
Status = Job.Status
LEASE = dt.timedelta(seconds=30)


def dead_job(**options: object) -> Job:
    job = always_fails.using(**options).enqueue("x")
    Job.objects.filter(pk=job.pk).update(
        status=Status.DEAD, attempts=3, finished_at=timezone.now(), last_error="boom"
    )
    return job


def test_retry_requeues_dead_jobs_with_fresh_attempts() -> None:
    job = dead_job()
    queued = add.enqueue(1, 1)

    assert dequeue.retry([job.pk, queued.pk]) == 1  # the queued one isn't dead

    job.refresh_from_db()
    assert (job.status, job.attempts, job.max_attempts) == (Status.QUEUED, 3, 6)
    assert job.finished_at is None
    claimed = {j.pk: j for j in dequeue.claim("w", queues=["default"], limit=5, lease=LEASE)}
    assert claimed[job.pk].attempts == 4  # the fencing token keeps counting up


def test_retry_skips_a_job_whose_key_is_taken_again() -> None:
    old = dead_job(key="k")
    always_fails.using(key="k").enqueue("x")  # the dead job freed the key; a new one took it
    other = dead_job()

    assert dequeue.retry([old.pk, other.pk]) == 1
    assert Job.objects.get(pk=old.pk).status == Status.DEAD


def test_cancel_leaves_running_jobs_alone() -> None:
    queued, running, dead = add.enqueue(1, 1), add.enqueue(2, 2), dead_job()
    Job.objects.filter(pk=running.pk).update(status=Status.RUNNING)

    assert dequeue.cancel([queued.pk, running.pk, dead.pk]) == 2

    assert Job.objects.get(pk=running.pk).status == Status.RUNNING
    assert Job.objects.get(pk=queued.pk).finished_at is not None


def test_purge_deletes_only_old_finished_jobs() -> None:
    long_ago = timezone.now() - dt.timedelta(days=8)
    old_done, old_cancelled, recent_done = add.enqueue(1, 1), add.enqueue(2, 2), add.enqueue(3, 3)
    Job.objects.filter(pk__in=[old_done.pk, recent_done.pk]).update(status=Status.SUCCEEDED)
    Job.objects.filter(pk=old_cancelled.pk).update(status=Status.CANCELLED)
    Job.objects.filter(pk__in=[old_done.pk, old_cancelled.pk]).update(finished_at=long_ago)
    Job.objects.filter(pk=recent_done.pk).update(finished_at=timezone.now())
    old_dead = dead_job()
    Job.objects.filter(pk=old_dead.pk).update(finished_at=long_ago)
    add.enqueue(4, 4)

    assert purge.call(days=7, batch=1) == 2  # several batches

    assert Job.objects.count() == 3  # recent, dead (waits for a human) and queued


def test_stats_snapshot() -> None:
    add.enqueue(1, 1)
    add.using(run_at=timezone.now() + dt.timedelta(hours=1)).enqueue(1, 1)
    dead_job()
    done = add.enqueue(2, 2)
    Job.objects.filter(pk=done.pk).update(status=Status.SUCCEEDED, finished_at=timezone.now())

    snap = stats.snapshot()

    assert snap.counts == {"default": {"queued": 2, "succeeded": 1, "dead": 1}}
    assert set(snap.oldest_ready) == {"default"}  # the future job isn't ready yet
    assert (len(snap.per_minute), snap.per_minute[-1]) == (60, 1)


def test_admin_dashboard_and_actions() -> None:
    User.objects.create_superuser("admin", "admin@example.com", "pw")
    client = Client()
    client.login(username="admin", password="pw")  # noqa: S106 - test user
    job = dead_job()

    page = client.get("/admin/pgqueue/job/")
    assert page.status_code == 200
    assert b"oldest ready" in page.content and b"always_fails" in page.content

    client.post("/admin/pgqueue/job/", {"action": "retry", "_selected_action": [job.pk]})
    assert Job.objects.get(pk=job.pk).status == Status.QUEUED
    client.post("/admin/pgqueue/job/", {"action": "cancel", "_selected_action": [job.pk]})
    assert Job.objects.get(pk=job.pk).status == Status.CANCELLED

    assert client.get(f"/admin/pgqueue/job/{job.pk}/change/").status_code == 200
    assert client.get("/admin/pgqueue/schedule/add/").status_code == 200


def test_view_only_staff_cannot_retry() -> None:
    staff = User.objects.create_user("viewer", password="pw", is_staff=True)  # noqa: S106 - test user
    staff.user_permissions.add(Permission.objects.get(codename="view_job"))
    client = Client()
    client.login(username="viewer", password="pw")  # noqa: S106 - test user
    job = dead_job()

    client.post("/admin/pgqueue/job/", {"action": "retry", "_selected_action": [job.pk]})

    assert Job.objects.get(pk=job.pk).status == Status.DEAD
