"""URLs for the read-only jobs dashboard (see pgqueue.views)."""

from django.urls import path

from pgqueue import views

app_name = "pgqueue"

urlpatterns = [
    path("", views.dashboard, name="dashboard"),
    path("api/overview/", views.overview, name="overview"),
    path("api/jobs/<int:pk>/", views.job_detail, name="job"),
]
