"""The @task API, transactional enqueue and idempotency keys."""

import datetime as dt

import pytest
from django.db import transaction
from django.utils import timezone

from example.shop.models import Order
from example.shop.tasks import add, send_invoice
from pgqueue.api import UnknownTask, get_task, task
from pgqueue.models import Job

pytestmark = pytest.mark.django_db


def test_enqueue_stores_arguments_and_options() -> None:
    later = timezone.now() + dt.timedelta(hours=1)

    job = send_invoice.using(priority=10, run_at=later).enqueue(order_id=7)

    job.refresh_from_db()
    assert job.task == "example.shop.tasks.send_invoice"
    assert (job.queue, job.priority, job.run_at, job.max_attempts) == ("emails", 10, later, 4)
    assert (job.args, job.kwargs, job.status) == ([], {"order_id": 7}, Job.Status.QUEUED)


def test_using_returns_a_copy() -> None:
    urgent = add.using(priority=50)
    assert (urgent.priority, add.priority) == (50, 0)


def test_enqueue_rolls_back_with_the_callers_transaction() -> None:
    with pytest.raises(RuntimeError), transaction.atomic():
        order = Order.objects.create(email="a@b.co", total_cents=100)
        send_invoice.enqueue(order_id=order.pk)
        raise RuntimeError("payment failed")

    assert not Job.objects.exists()  # no orphan job pointing at a missing order


def test_idempotency_key_returns_the_existing_job() -> None:
    first = add.using(key="sum-1").enqueue(1, 2)
    second = add.using(key="sum-1").enqueue(1, 2)

    assert first.pk == second.pk
    assert Job.objects.count() == 1


def test_duplicate_key_does_not_break_the_callers_transaction() -> None:
    add.using(key="k").enqueue(1, 1)
    with transaction.atomic():
        add.using(key="k").enqueue(1, 1)
        Order.objects.create(email="a@b.co", total_cents=1)  # still usable afterwards

    assert Order.objects.count() == 1


def test_key_can_be_reused_once_the_job_is_dead() -> None:
    old = add.using(key="k").enqueue(1, 1)
    Job.objects.filter(pk=old.pk).update(status=Job.Status.DEAD)

    new = add.using(key="k").enqueue(1, 1)

    assert new.pk != old.pk


def test_key_freed_between_insert_and_lookup_is_taken(monkeypatch: pytest.MonkeyPatch) -> None:
    old = add.using(key="k").enqueue(1, 1)
    real_filter = Job.objects.filter

    def cancel_old_first(*args: object, **kwargs: object) -> object:
        # Runs after the INSERT hit the old job's key: the old job is cancelled
        # just before enqueue looks it up.
        monkeypatch.setattr(Job.objects, "filter", real_filter)
        real_filter(pk=old.pk).update(status=Job.Status.CANCELLED)
        return real_filter(*args, **kwargs)

    monkeypatch.setattr(Job.objects, "filter", cancel_old_first)
    new = add.using(key="k").enqueue(1, 1)

    assert new.pk != old.pk
    assert new.status == Job.Status.QUEUED


def test_arguments_must_be_json() -> None:
    with pytest.raises(TypeError, match="JSON-serialisable"):
        add.enqueue(timezone.now(), 1)


def test_invalid_options_are_rejected() -> None:
    with pytest.raises(ValueError, match="priority"):
        add.using(priority=101)
    with pytest.raises(ValueError, match="timezone-aware"):
        add.using(run_at=dt.datetime(2030, 1, 1))  # noqa: DTZ001 - testing the naive case


def test_registry() -> None:
    @task(queue="q")
    def local_task() -> None: ...

    assert get_task(local_task.name) is local_task
    assert local_task.call() is None
    with pytest.raises(UnknownTask):
        get_task("nope.missing")
