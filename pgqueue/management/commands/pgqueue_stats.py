"""Prints job counts per queue and status: python manage.py pgqueue_stats"""

from typing import Any

from django.core.management.base import BaseCommand

from pgqueue import stats
from pgqueue.models import Job


class Command(BaseCommand):
    help = "Show job counts per queue and status, backlog age and last-hour throughput."

    def handle(self, *args: Any, **opts: Any) -> None:
        snap = stats.snapshot()
        statuses = Job.Status.values
        self.stdout.write(
            f"{'queue':<20}" + "".join(f"{s:>11}" for s in statuses) + "  oldest ready"
        )
        for queue, counts in snap.counts.items():
            oldest = snap.oldest_ready.get(queue)
            cells = "".join(f"{counts.get(s, 0):>11}" for s in statuses)
            self.stdout.write(f"{queue:<20}{cells}  {oldest or '-'}")
        self.stdout.write(f"succeeded in the last hour: {sum(snap.per_minute)}")
