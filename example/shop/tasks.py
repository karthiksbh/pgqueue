"""Background tasks for the example shop (also used by the tests)."""

import time

from django.tasks import TaskContext
from django.tasks import task as django_task

from example.shop.models import Invoice, Order
from pgqueue.api import task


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
