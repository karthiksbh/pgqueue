# PGQueue

[![CI](https://github.com/karthiksbh/pgqueue/actions/workflows/ci.yml/badge.svg)](https://github.com/karthiksbh/pgqueue/actions/workflows/ci.yml)
![Python 3.13](https://img.shields.io/badge/python-3.13-blue)
![Django 6.0](https://img.shields.io/badge/django-6.0-green)
![Postgres 16](https://img.shields.io/badge/postgres-16-336791)
[![License: MIT](https://img.shields.io/badge/license-MIT-lightgrey)](LICENSE)

A durable background-job queue for Django that runs on **Postgres alone**: no Redis, no RabbitMQ. Jobs are never lost, even when workers crash.

**Why Postgres?** Your jobs live in the same database as your data, so enqueueing a job commits or rolls back with the rows it's about. There's no "order saved but email job lost" window, and one less service to run.

```python
from django.db import transaction
from pgqueue.api import task


@task(queue="emails", retries=5)
def send_invoice(order_id: int) -> None: ...


with transaction.atomic():
    order = Order.objects.create(...)
    send_invoice.enqueue(order_id=order.pk)  # commits with the order, or not at all

send_invoice.using(run_at=tomorrow_9am).enqueue(order_id=42)  # scheduled
send_invoice.using(key="invoice-42").enqueue(order_id=42)  # at most one live job per key
```

```bash
python manage.py pgqueue_worker --queues default,emails --concurrency 8 --with-scheduler
python manage.py pgqueue_stats
```

## What works today
- `FOR UPDATE SKIP LOCKED` claiming: many workers, no double pickups, no lock waits.
- Leases with heartbeats: a crashed worker's jobs are retried within one lease (default 30 s).
- Fencing tokens: a worker that lost its lease can't overwrite a newer attempt.
- Transactional enqueue and idempotency keys.
- Retries with exponential backoff and jitter, then a `dead` state with the traceback.
- Graceful shutdown: running jobs finish; anything left is released for other workers.
- Survives dropped database connections (e.g. a Postgres restart) without losing threads or jobs.
- `LISTEN/NOTIFY` wake-ups: an idle worker starts a new job in ~6 ms (p50), with polling as the fallback.
- Priorities (-100..100) and scheduled `run_at` jobs; one worker per queue for per-queue concurrency.
- Recurring jobs (`Schedule` rows with cron expressions), safe with any number of schedulers running.
- `pgqueue.tasks.purge` to delete old finished jobs in batches.
- An admin dashboard: counts per queue and status, backlog age, last-hour throughput, Retry/Cancel.
- A Django Tasks backend: code written with `django.tasks` runs on PGQueue workers.

## How it works

- **Claiming:** workers take jobs with `SELECT … FOR UPDATE SKIP LOCKED`, so many workers can pull from one table without blocking each other or taking the same job.
- **Leases and heartbeats:** a claimed job is leased to its worker for 30 s, and a heartbeat renews the lease every 10 s. If a worker dies, its leases expire, and a reaper running inside every worker puts the jobs back in the queue.
- **Fencing:** the attempt number works as a fencing token. Every write that finishes a job checks it, so a worker that froze and lost its lease can't overwrite the newer attempt's result.
- **Delivery:** at-least-once. A job can run again after a crash, so tasks should be idempotent. Idempotency keys stop duplicate *enqueues*.
- **Wake-ups:** `enqueue()` sends `pg_notify` and idle workers `LISTEN`, so pickup takes milliseconds. Polling is the fallback for scheduled jobs and missed notifications.
- **Time:** every lease and schedule uses the database clock (`clock_timestamp()`), never a worker's clock.

## Installation

```python
# settings.py
INSTALLED_APPS = [..., "pgqueue"]
```

```bash
python manage.py migrate
python manage.py pgqueue_worker --queues default
```

## Django Tasks

```python
TASKS = {"default": {"BACKEND": "pgqueue.backend.PGQueueBackend", "QUEUES": ["default", "emails"]}}
```

## Recurring jobs

Add a `Schedule` in the admin (or in code), then run `pgqueue_worker --with-scheduler` or `pgqueue_scheduler`:

```python
Schedule.objects.create(
    name="pgqueue-purge", cron="@daily", task="pgqueue.tasks.purge", kwargs={"days": 7}
)
```

Cron times are UTC. A scheduler that was down fires each missed schedule once, not once per missed slot.

## Development

```bash
docker compose up -d      # Postgres on 127.0.0.1:5434
uv sync
uv run python manage.py migrate
uv run pytest
```
