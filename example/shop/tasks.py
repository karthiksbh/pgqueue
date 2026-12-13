"""Background tasks for the example shop (also used by the tests)."""

import os
import random
import time

from django.db import transaction
from django.tasks import TaskContext
from django.tasks import task as django_task

from example.shop.models import ChaosEffect, ChaosExecution, Invoice, Order
from pgqueue.api import current_job, task


@task(queue="emails", retries=3)
def send_invoice(order_id: int) -> dict[str, int]:
    """Sends the order's invoice once, however many times the job runs."""
    order = Order.objects.get(pk=order_id)
    invoice, created = Invoice.objects.get_or_create(order=order)
    # A real app would email here only when `created`.
    return {"invoice_id": invoice.pk, "created": int(created)}


@task
def add(a: int, b: int) -> int:
    return a + b


@task(retries=2)
def always_fails(message: str) -> None:
    raise RuntimeError(message)


@task
def sleep_for(seconds: float) -> float:
    time.sleep(seconds)
    return seconds


@task
def which_attempt() -> int:
    return current_job().attempts


@task(queue="chaos", retries=20)
def chaos_job(n: int) -> dict[str, int]:
    """A chaos-test job (see the `chaos` command).

    Records this execution and applies its effect in one transaction, then dawdles
    so that kills often land after the effect but before the job is marked done:
    exactly the case that makes a job run twice.
    """
    attempt = current_job().attempts
    with transaction.atomic():
        ChaosExecution.objects.create(n=n, attempt=attempt, pid=os.getpid())
        ChaosEffect.objects.bulk_create([ChaosEffect(n=n)], ignore_conflicts=True)
    time.sleep(random.uniform(0.005, 0.05))  # noqa: S311 - test timing
    return {"attempt": attempt}


# Written against django.tasks, run by PGQueue through pgqueue.backend.
@django_task(priority=5)
def multiply(a: int, b: int) -> int:
    return a * b


@django_task(takes_context=True)
def attempt_number(context: TaskContext) -> int:
    return context.attempt


@django_task
async def async_double(n: int) -> int:
    return n * 2


@django_task
def django_fails() -> None:
    raise ValueError("bad input")


# Benchmark tasks (bench/run.py); bench/celery_app.py has the Celery twins.
@task(queue="bench", retries=0)
def bench_noop() -> None:
    pass


@task(queue="bench", retries=0)
def bench_stamp(sent: float) -> float:
    """Returns how long the job waited between enqueue and start, in seconds."""
    return time.time() - sent


@task(queue="bench", retries=3)
def bench_slow(seconds: float) -> None:
    time.sleep(seconds)
