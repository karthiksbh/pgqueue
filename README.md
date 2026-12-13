# PGQueue

A durable background-job queue for Django that runs on **Postgres alone**: no Redis, no RabbitMQ. Jobs are never lost, even when workers crash.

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

## Not in scope

Workflows and chains, result backends beyond the JSON `result` column, multiple databases, and use without Django.

## Development

```bash
docker compose up -d      # Postgres on 127.0.0.1:5434
uv sync
uv run python manage.py migrate
uv run pytest
```
