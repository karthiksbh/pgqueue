"""Queue health numbers, shared by the admin dashboard and `pgqueue_stats`."""

import datetime as dt
from dataclasses import dataclass

from django.db.models import Count, Min
from django.db.models.functions import TruncMinute

from pgqueue.db import db_now
from pgqueue.models import Job


@dataclass(frozen=True)
class Stats:
    """A snapshot of the queue.

    Attributes:
        counts: {queue: {status: number of jobs}}.
        oldest_ready: How long the oldest ready job has been waiting, per queue.
        per_minute: Jobs succeeded in each of the last 60 minutes, oldest first.
        now: The database time the snapshot was taken.
    """

    counts: dict[str, dict[str, int]]
    oldest_ready: dict[str, dt.timedelta]
    per_minute: list[int]
    now: dt.datetime


def snapshot() -> Stats:
    """Returns current counts, backlog age and throughput."""
    now = db_now()
    counts: dict[str, dict[str, int]] = {}
    for row in Job.objects.values("queue", "status").annotate(n=Count("id")).order_by("queue"):
        counts.setdefault(row["queue"], {})[row["status"]] = row["n"]
    ready = Job.objects.filter(status=Job.Status.QUEUED, run_at__lte=now)
    oldest_ready = {
        row["queue"]: now - row["oldest"]
        for row in ready.values("queue").annotate(oldest=Min("run_at")).order_by("queue")
    }
    start = now.replace(second=0, microsecond=0) - dt.timedelta(minutes=59)
    finished = (
        Job.objects.filter(status=Job.Status.SUCCEEDED, finished_at__gte=start)
        .annotate(minute=TruncMinute("finished_at"))
        .values("minute")
        .annotate(n=Count("id"))
    )
    by_minute = {row["minute"]: row["n"] for row in finished}
    per_minute = [by_minute.get(start + dt.timedelta(minutes=i), 0) for i in range(60)]
    return Stats(counts, oldest_ready, per_minute, now)
