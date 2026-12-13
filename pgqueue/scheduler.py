"""Recurring jobs: enqueues each Schedule's task when its cron time comes round.

Any number of schedulers can run at once (one per worker with --with-scheduler,
or `pgqueue_scheduler` processes) without firing a slot twice, and no leader
election is needed. Two things make a fire happen exactly once:

1. Advancing `last_fired` is a conditional UPDATE (`... WHERE last_fired < slot`)
   in the same transaction as the enqueue. A second scheduler racing for the
   same slot blocks on the row lock, re-checks the condition after the first
   commits, updates nothing and skips.
2. The job's idempotency key is `schedule:<name>:<slot>`, so even a scheduler
   with a stale view can't enqueue a slot that's already live.
"""

import datetime as dt
import logging

from django.db import transaction
from django.db.models import Q

from pgqueue import cron
from pgqueue.api import UnknownTask, get_task
from pgqueue.db import db_now
from pgqueue.models import Schedule

logger = logging.getLogger(__name__)


def fire_due() -> int:
    """Enqueues every enabled schedule whose next slot has passed.

    A schedule that missed several slots (no scheduler was running) fires once,
    for the latest one.

    Returns:
        How many schedules this call fired.
    """
    now = db_now()
    fired = 0
    for schedule in Schedule.objects.filter(enabled=True):
        try:
            slot = cron.latest_between(
                cron.parse(schedule.cron), schedule.last_fired or schedule.created_at, now
            )
        except cron.CronError:
            logger.exception("schedule %s has a bad cron expression", schedule.name)
            continue
        if slot is not None and _fire(schedule, slot):
            fired += 1
    return fired


def _fire(schedule: Schedule, slot: dt.datetime) -> bool:
    """Enqueues one slot of `schedule`, unless another scheduler got there first."""
    with transaction.atomic():
        won = (
            Schedule.objects.filter(pk=schedule.pk)
            .filter(Q(last_fired__isnull=True) | Q(last_fired__lt=slot))
            .update(last_fired=slot)
        )
        if not won:
            return False
        try:
            task = get_task(schedule.task)
        except UnknownTask:
            # Still commit last_fired: retrying every tick would only repeat this error.
            logger.error(
                "schedule %s: no @task named %s; slot skipped", schedule.name, schedule.task
            )
            return False
        key = f"schedule:{schedule.name}:{slot.isoformat()}"
        job = task.using(key=key).enqueue(*schedule.args, **schedule.kwargs)
    logger.info("schedule %s fired for %s -> job %s", schedule.name, slot, job.pk)
    return True
