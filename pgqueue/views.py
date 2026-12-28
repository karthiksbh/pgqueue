"""The read-only jobs dashboard: a React page and the JSON it polls.

Mount it with ``path("pgqueue/", include("pgqueue.urls"))``. Only active staff
users with the ``pgqueue.view_job`` permission can open it, the same people who
can see jobs in the admin, because job arguments and errors may hold app data.
"""

from collections.abc import Callable
from functools import wraps
from typing import Any

from django.apps import apps
from django.contrib.auth.views import redirect_to_login
from django.http import HttpRequest, HttpResponse, JsonResponse
from django.shortcuts import get_object_or_404, render

from pgqueue import stats
from pgqueue.models import Job

RECENT_JOBS = 50

# The list leaves out args, kwargs, result and last_error: they can be large and
# are only needed when a job is opened.
_LIST_FIELDS = (
    "id",
    "task",
    "queue",
    "status",
    "priority",
    "attempts",
    "max_attempts",
    "run_at",
    "created_at",
    "started_at",
    "finished_at",
)

type View = Callable[..., HttpResponse]


def _can_view(request: HttpRequest) -> bool:
    user = request.user
    return user.is_active and user.is_staff and user.has_perm("pgqueue.view_job")


def _viewers_only(*, api: bool) -> Callable[[View], View]:
    def decorate(view: View) -> View:
        @wraps(view)
        def wrapper(request: HttpRequest, *args: Any, **kwargs: Any) -> HttpResponse:
            if _can_view(request):
                return view(request, *args, **kwargs)
            if api:
                return JsonResponse({"error": "forbidden"}, status=403)
            # The admin's login page when there is one, else the project's LOGIN_URL.
            admin = apps.is_installed("django.contrib.admin")
            return redirect_to_login(request.get_full_path(), "admin:login" if admin else None)

        return wrapper

    return decorate


@_viewers_only(api=False)
def dashboard(request: HttpRequest) -> HttpResponse:
    """Renders the page; the React app then polls `overview`."""
    return render(request, "pgqueue/dashboard.html")


@_viewers_only(api=True)
def overview(request: HttpRequest) -> JsonResponse:
    """Returns queue counts, last-hour throughput and the newest jobs.

    Query parameters ``status`` and ``queue`` narrow the job list (not the counts).
    """
    status = request.GET.get("status", "")
    if status and status not in Job.Status.values:
        return JsonResponse({"error": f"unknown status {status!r}"}, status=400)
    jobs = Job.objects.order_by("-id")
    if status:
        jobs = jobs.filter(status=status)
    if queue := request.GET.get("queue", ""):
        jobs = jobs.filter(queue=queue)

    snap = stats.snapshot()
    totals = dict.fromkeys(Job.Status.values, 0)
    for by_status in snap.counts.values():
        for name, n in by_status.items():
            totals[name] += n
    queues = [
        {
            "name": name,
            "counts": {s: by_status.get(s, 0) for s in Job.Status.values},
            "oldest_ready_seconds": (
                snap.oldest_ready[name].total_seconds() if name in snap.oldest_ready else None
            ),
        }
        for name, by_status in snap.counts.items()
    ]
    return JsonResponse(
        {
            "now": snap.now,
            "statuses": Job.Status.values,
            "totals": totals,
            "per_minute": snap.per_minute,
            "queues": queues,
            "jobs": list(jobs.values(*_LIST_FIELDS)[:RECENT_JOBS]),
        }
    )


@_viewers_only(api=True)
def job_detail(request: HttpRequest, pk: int) -> JsonResponse:
    """Returns one job with its arguments, result, error and lease."""
    job = get_object_or_404(Job, pk=pk)
    return JsonResponse(
        {
            "id": job.pk,
            "args": job.args,
            "kwargs": job.kwargs,
            "result": job.result,
            "last_error": job.last_error,
            "idempotency_key": job.idempotency_key,
            "lease_owner": job.lease_owner,
            "lease_expires": job.lease_expires,
        }
    )
