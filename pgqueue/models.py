"""The tables: jobs (claimed with SELECT ... FOR UPDATE SKIP LOCKED) and recurring schedules."""

from django.core.exceptions import ValidationError
from django.db import models
from django.db.models import Q
from django.utils import timezone

from pgqueue import cron
from pgqueue.db import DbNow


class Job(models.Model):
    """A unit of background work and its lifecycle.

    Attributes:
        attempts: How many times a worker has claimed this job. Doubles as the
            fencing token: a worker may only finish the attempt it claimed.
        lease_owner: The worker currently running it.
        lease_expires: When the lease runs out unless the worker's heartbeat
            extends it. An expired lease means the worker is presumed dead.
        idempotency_key: Optional key; at most one live job per key.
    """

    class Status(models.TextChoices):
        QUEUED = "queued"
        RUNNING = "running"
        SUCCEEDED = "succeeded"
        DEAD = "dead"  # out of attempts; waits for a human to retry or cancel it
        CANCELLED = "cancelled"

    queue = models.CharField(max_length=100, default="default")
    task = models.CharField(max_length=255)  # registry name, e.g. "shop.tasks.send_invoice"
    args = models.JSONField(default=list)
    kwargs = models.JSONField(default=dict)
    priority = models.SmallIntegerField(default=0)  # -100..100, higher runs first
    status = models.CharField(max_length=16, choices=Status.choices, default=Status.QUEUED)
    run_at = models.DateTimeField(db_default=DbNow())
    attempts = models.PositiveIntegerField(default=0)
    max_attempts = models.PositiveIntegerField(default=6)
    # NULL, not "", when unused: NULLs never collide in the unique index below.
    idempotency_key = models.CharField(max_length=255, null=True, blank=True)  # noqa: DJ001
    lease_owner = models.CharField(max_length=100, null=True, blank=True)  # noqa: DJ001 - NULL = unleased
    lease_expires = models.DateTimeField(null=True, blank=True)
    last_error = models.TextField(blank=True)
    result = models.JSONField(null=True, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    started_at = models.DateTimeField(null=True, blank=True)
    finished_at = models.DateTimeField(null=True, blank=True)

    LIVE_STATUSES = (Status.QUEUED, Status.RUNNING, Status.SUCCEEDED)

    class Meta:
        db_table = "pgqueue_job"
        indexes = [
            # The dequeue query only touches ready jobs, in exactly this order.
            models.Index(
                fields=["queue", "-priority", "run_at", "id"],
                name="pgqueue_ready",
                condition=Q(status="queued"),
            ),
            # The reaper looks for running jobs whose lease ran out.
            models.Index(
                fields=["lease_expires"], name="pgqueue_leases", condition=Q(status="running")
            ),
            # Purging old finished jobs.
            models.Index(
                fields=["finished_at"],
                name="pgqueue_finished",
                condition=Q(status__in=["succeeded", "cancelled"]),
            ),
        ]
        constraints = [
            models.UniqueConstraint(
                fields=["idempotency_key"],
                name="pgqueue_one_live_job_per_key",
                condition=Q(
                    idempotency_key__isnull=False, status__in=["queued", "running", "succeeded"]
                ),
            ),
            models.CheckConstraint(
                condition=Q(priority__gte=-100, priority__lte=100), name="pgqueue_priority_range"
            ),
        ]

    def __str__(self) -> str:
        return f"Job {self.pk} {self.task} ({self.status})"


class Schedule(models.Model):
    """A task enqueued on a cron schedule (times in UTC).

    Attributes:
        name: Unique name; part of each fired job's idempotency key.
        cron: Five-field cron expression or @alias, see pgqueue.cron.
        task: Registry name of the @task to enqueue.
        last_fired: The most recent fire time already enqueued. Starts empty,
            meaning the first fire is the first slot after `created_at`.
    """

    name = models.CharField(max_length=100, unique=True)
    cron = models.CharField(max_length=100)
    task = models.CharField(max_length=255)
    args = models.JSONField(default=list, blank=True)
    kwargs = models.JSONField(default=dict, blank=True)
    enabled = models.BooleanField(default=True)
    last_fired = models.DateTimeField(null=True, blank=True)
    created_at = models.DateTimeField(db_default=DbNow())

    class Meta:
        db_table = "pgqueue_schedule"

    def __str__(self) -> str:
        return f"{self.name} ({self.cron})"

    def clean(self) -> None:
        from pgqueue.api import UnknownTask, get_task  # api imports this module

        errors = {}
        try:
            cron.next_after(cron.parse(self.cron), timezone.now())  # also: does it ever fire?
        except cron.CronError as exc:
            errors["cron"] = str(exc)
        try:
            get_task(self.task)
        except UnknownTask:
            errors["task"] = f"No @task named {self.task!r} is registered."
        if errors:
            raise ValidationError(errors)
