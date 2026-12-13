"""Day 10: recurring jobs fire once per slot, however many schedulers run."""

import datetime as dt
import threading

import pytest
from django.core.exceptions import ValidationError
from django.db import connection
from django.utils import timezone

from example.shop.tasks import add
from pgqueue import scheduler
from pgqueue.models import Job, Schedule


def make_schedule(*, minutes_ago: int, cron: str = "* * * * *", **fields: object) -> Schedule:
    """A schedule created `minutes_ago`, so its slots since then are due."""
    created = timezone.now() - dt.timedelta(minutes=minutes_ago)
    schedule = Schedule.objects.create(name="sums", cron=cron, task=add.name, args=[2, 3], **fields)
    Schedule.objects.filter(pk=schedule.pk).update(created_at=created)
    return schedule


@pytest.mark.django_db
def test_fires_the_latest_missed_slot_once() -> None:
    make_schedule(minutes_ago=10)

    assert scheduler.fire_due() == 1
    assert scheduler.fire_due() == 0  # nothing new until the next minute

    job = Job.objects.get()
    schedule = Schedule.objects.get()
    assert (job.task, job.args) == (add.name, [2, 3])
    assert job.idempotency_key == f"schedule:sums:{schedule.last_fired.isoformat()}"
    assert timezone.now() - schedule.last_fired < dt.timedelta(minutes=1)


@pytest.mark.django_db
def test_waits_for_the_first_slot_after_creation() -> None:
    make_schedule(minutes_ago=0, cron="0 0 1 1 *")  # next 1 January

    assert scheduler.fire_due() == 0
    assert not Job.objects.exists()


@pytest.mark.django_db
def test_disabled_and_unknown_task_schedules_dont_enqueue() -> None:
    make_schedule(minutes_ago=5, enabled=False)
    Schedule.objects.create(name="gone", cron="* * * * *", task="gone.tasks.removed")
    Schedule.objects.filter(name="gone").update(created_at=timezone.now() - dt.timedelta(hours=1))

    assert scheduler.fire_due() == 0
    assert not Job.objects.exists()
    assert Schedule.objects.get(name="gone").last_fired is not None  # skipped, not retried forever


@pytest.mark.django_db(transaction=True)
def test_concurrent_schedulers_never_double_fire() -> None:
    make_schedule(minutes_ago=3)
    barrier = threading.Barrier(8)

    def run() -> None:
        try:
            barrier.wait()
            scheduler.fire_due()
        finally:
            connection.close()

    threads = [threading.Thread(target=run) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert Job.objects.count() == 1


@pytest.mark.django_db
def test_validation_catches_bad_cron_and_unknown_tasks() -> None:
    schedule = Schedule(name="bad", cron="61 * * * *", task="nope.missing")
    with pytest.raises(ValidationError) as caught:
        schedule.full_clean()
    assert set(caught.value.message_dict) == {"cron", "task"}

    Schedule(name="ok", cron="@daily", task=add.name).full_clean()
