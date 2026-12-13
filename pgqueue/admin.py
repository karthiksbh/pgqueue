"""The admin dashboard: queue counts and throughput, jobs with Retry/Cancel, schedules."""

from typing import Any

from django.contrib import admin, messages
from django.db.models import QuerySet
from django.http import HttpRequest, HttpResponse

from pgqueue import dequeue, stats
from pgqueue.models import Job, Schedule


@admin.register(Job)
class JobAdmin(admin.ModelAdmin):
    list_display = [
        "id",
        "task",
        "queue",
        "status",
        "priority",
        "attempts",
        "run_at",
        "lease_owner",
        "lease_expires",
        "finished_at",
    ]
    list_filter = ["status", "queue"]
    search_fields = ["task", "idempotency_key"]
    ordering = ["-id"]
    actions = ["retry", "cancel"]
    show_full_result_count = False  # COUNT(*) on a big queue table is slow

    def has_add_permission(self, request: HttpRequest) -> bool:
        return False  # jobs come from enqueue(), not forms

    def get_readonly_fields(self, request: HttpRequest, obj: Any = None) -> list[str]:
        # Editing a job by hand would bypass fencing; state changes go through the actions.
        return [field.name for field in Job._meta.fields]

    @admin.action(description="Retry selected dead or cancelled jobs", permissions=["change"])
    def retry(self, request: HttpRequest, queryset: QuerySet[Job]) -> None:
        ids = list(queryset.values_list("pk", flat=True))
        done = dequeue.retry(ids)
        self._report(
            request,
            done,
            len(ids),
            "requeued",
            "only dead or cancelled jobs, with no live duplicate key",
        )

    @admin.action(description="Cancel selected queued or dead jobs", permissions=["change"])
    def cancel(self, request: HttpRequest, queryset: QuerySet[Job]) -> None:
        ids = list(queryset.values_list("pk", flat=True))
        self._report(
            request, dequeue.cancel(ids), len(ids), "cancelled", "running jobs can't be cancelled"
        )

    def changelist_view(
        self, request: HttpRequest, extra_context: dict[str, Any] | None = None
    ) -> HttpResponse:
        snap = stats.snapshot()
        peak = max(snap.per_minute) or 1
        context = {
            "statuses": Job.Status.values,
            "rows": [
                (
                    queue,
                    [by_status.get(s, 0) for s in Job.Status.values],
                    snap.oldest_ready.get(queue),
                )
                for queue, by_status in snap.counts.items()
            ],
            "bars": [(n, round(100 * n / peak)) for n in snap.per_minute],
            "last_hour": sum(snap.per_minute),
        }
        return super().changelist_view(request, {**(extra_context or {}), "pgqueue": context})

    def _report(self, request: HttpRequest, done: int, selected: int, verb: str, why: str) -> None:
        self.message_user(request, f"{done} of {selected} jobs {verb}.")
        if done < selected:
            self.message_user(request, f"The rest were skipped: {why}.", messages.WARNING)


@admin.register(Schedule)
class ScheduleAdmin(admin.ModelAdmin):
    list_display = ["name", "cron", "task", "enabled", "last_fired"]
    list_filter = ["enabled"]
    search_fields = ["name", "task"]
    readonly_fields = ["last_fired", "created_at"]
