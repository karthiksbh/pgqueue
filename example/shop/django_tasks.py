"""Tasks written against django.tasks (Django 6.0+), run by PGQueue through pgqueue.backend.

Kept out of tasks.py so the example project still loads on Django 5.2.
"""

from django.tasks import TaskContext
from django.tasks import task as django_task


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
