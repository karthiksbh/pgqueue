"""Database helpers shared by models and queries."""

import datetime as dt

from django.db import connection
from django.db.models import DateTimeField, Func

# Postgres NOTIFY channel; the payload is the queue name.
CHANNEL = "pgqueue"


class DbNow(Func):
    """The database's current time: clock_timestamp(), not now().

    now() is frozen at the start of the transaction, which would make a job
    enqueued later in the same (or a long-running) transaction look like it's
    in the future. All queue timing uses the database clock, never the worker's,
    so clock skew between machines can't expire a healthy lease early.
    """

    template = "clock_timestamp()"
    output_field = DateTimeField()


def db_now() -> dt.datetime:
    """Returns the database's current time (see DbNow)."""
    with connection.cursor() as cursor:
        cursor.execute("SELECT clock_timestamp()")
        return cursor.fetchone()[0]


def notify(queue: str) -> None:
    """Wakes idle workers listening for `queue`.

    Postgres delivers a NOTIFY when the transaction commits, and drops it on
    rollback, so a worker is never woken for a job that doesn't exist. Repeats
    within one transaction are merged into one notification.
    """
    with connection.cursor() as cursor:
        cursor.execute("SELECT pg_notify(%s, %s)", [CHANNEL, queue])
