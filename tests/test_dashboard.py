"""The read-only jobs dashboard: who can open it and what its JSON reports."""

import pytest
from django.contrib.auth.models import Permission, User
from django.test import Client, modify_settings, override_settings
from django.utils import timezone

from example.shop.tasks import add, always_fails, send_invoice
from pgqueue.models import Job

pytestmark = pytest.mark.django_db
Status = Job.Status


def viewer() -> Client:
    user = User.objects.create_user("viewer", password="pw", is_staff=True)  # noqa: S106 - test user
    user.user_permissions.add(Permission.objects.get(codename="view_job"))
    client = Client()
    client.force_login(user)
    return client


def test_page_and_api_need_staff_with_view_permission() -> None:
    job = add.enqueue(1, 1)
    anonymous = Client()
    plain = Client()
    plain.force_login(User.objects.create_user("user"))
    staff_without_permission = Client()
    staff_without_permission.force_login(User.objects.create_user("staff", is_staff=True))

    page = anonymous.get("/pgqueue/")
    assert page.status_code == 302 and "/admin/login/" in page["Location"]
    for client in (anonymous, plain, staff_without_permission):
        assert client.get("/pgqueue/api/overview/").status_code == 403
        assert client.get(f"/pgqueue/api/jobs/{job.pk}/").status_code == 403

    page = viewer().get("/pgqueue/")
    assert page.status_code == 200
    assert b"pgqueue/dashboard/dashboard.js" in page.content


@override_settings(LOGIN_URL="/login/")
@modify_settings(INSTALLED_APPS={"remove": "django.contrib.admin"})
def test_page_uses_login_url_without_the_admin() -> None:
    page = Client().get("/pgqueue/")

    assert page.status_code == 302 and page["Location"].startswith("/login/?next=")


def test_overview_counts_and_filters() -> None:
    add.enqueue(1, 1)
    send_invoice.enqueue(1)
    failed = always_fails.enqueue("x")
    Job.objects.filter(pk=failed.pk).update(status=Status.DEAD, finished_at=timezone.now())
    client = viewer()

    data = client.get("/pgqueue/api/overview/").json()

    assert data["totals"] == {
        "queued": 2,
        "running": 0,
        "succeeded": 0,
        "dead": 1,
        "cancelled": 0,
    }
    queues = {q["name"]: q for q in data["queues"]}
    assert queues["emails"]["counts"]["queued"] == 1
    assert queues["default"]["oldest_ready_seconds"] >= 0
    assert len(data["per_minute"]) == 60
    assert [j["id"] for j in data["jobs"]][0] == failed.pk  # newest first
    assert "args" not in data["jobs"][0]  # left out of the list, see job_detail

    dead = client.get("/pgqueue/api/overview/?status=dead").json()
    assert [j["id"] for j in dead["jobs"]] == [failed.pk]
    assert dead["totals"]["queued"] == 2  # counts ignore the filter
    emails = client.get("/pgqueue/api/overview/?queue=emails").json()
    assert {j["task"] for j in emails["jobs"]} == {"example.shop.tasks.send_invoice"}
    assert client.get("/pgqueue/api/overview/?status=nope").status_code == 400


def test_job_detail() -> None:
    job = always_fails.using(key="k").enqueue("boom")
    Job.objects.filter(pk=job.pk).update(last_error="RuntimeError: boom")
    client = viewer()

    data = client.get(f"/pgqueue/api/jobs/{job.pk}/").json()

    assert data["args"] == ["boom"]
    assert (data["last_error"], data["idempotency_key"]) == ("RuntimeError: boom", "k")
    assert client.get("/pgqueue/api/jobs/999999/").status_code == 404
