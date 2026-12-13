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
- A chaos test that `kill -9`s, stops and freezes real workers under 100k jobs (results below).
- Benchmarks against Celery + Redis on the same machine and tasks (results below).
- `LISTEN/NOTIFY` wake-ups: an idle worker starts a new job ~9 ms after `enqueue()` is called (p50), with polling as the fallback.
- Priorities (-100..100) and scheduled `run_at` jobs; one worker per queue for per-queue concurrency.
- Recurring jobs (`Schedule` rows with cron expressions), safe with any number of schedulers running.
- `pgqueue.tasks.purge` to delete old finished jobs in batches.
- An admin dashboard: counts per queue and status, backlog age, last-hour throughput, Retry/Cancel.
- A Django Tasks backend: code written with `django.tasks` runs on PGQueue workers.

## Chaos test

`python manage.py chaos` enqueues 100,000 jobs, runs 8 worker processes (4 threads each), and keeps hitting a random worker until the queue drains. Each job records every execution and applies an idempotent effect; afterwards the database is checked for lost jobs, attempts that ran twice, and results written by a stale attempt.

| Hit | Workers hit | Lost | Attempts run twice | Stale results stored | Re-runs | Stale results rejected by fencing | Jobs/s |
|---|---|---|---|---|---|---|---|
| `kill -9` every ~3 s | 49 | 0 | 0 | 0 | 132 | 0 | 612 |
| `kill -9` every ~1 s | 188 | 0 | 0 | 0 | 367 | 0 | 498 |
| SIGTERM (graceful) every ~3 s | 40 | 0 | 0 | 0 | **0** | 0 | 642 |
| SIGSTOP past the lease, then SIGCONT | 15 | 0 | 0 | 0 | 45 | **45** | 644 |

- **Nothing lost, nothing double-claimed** in any run: all 100,000 jobs succeeded every time.
- **Re-runs only come from crashes.** Each `kill -9` re-runs at most the jobs that worker had in flight; graceful stops re-run none.
- **Fencing works:** frozen workers woke up and tried to finish 45 jobs that had been taken over; every one of those writes was rejected.
- **It found a real bug.** At 100k queued jobs each claim took 641 ms, because `queue = ANY(...)` stopped Postgres using the index. Claims now do one index scan per queue: 0.9 ms. See [the fix](pgqueue/dequeue.py).

Jobs sleep 5–50 ms; lease 5 s. One laptop (Ryzen 5 PRO 4650U, 6 cores / 12 threads, Postgres 16 in Docker). A shorter run is part of the test suite, so CI repeats it on every push.

```bash
uv run python manage.py chaos --jobs 100000 --workers 8 --mode kill   # or term, stop
```

## Benchmarks: PGQueue vs Celery + Redis

Same laptop, same no-op tasks, worker processes with 4 threads each on both sides. Celery 5 with Redis 7, `acks_late` on (so a crash re-runs the task, as in PGQueue), no result backend, `--pool threads`. Both log warnings only.

| Measure | PGQueue | Celery + Redis |
|---|---|---|
| Enqueue, 1 producer thread | 387 jobs/s | **1,324 jobs/s** |
| Enqueue, 8 producer threads | **979 jobs/s** | 895 jobs/s |
| Throughput, 1 worker × 4 threads | 491 jobs/s | **526 jobs/s** |
| Throughput, 4 workers × 4 threads | 1,410 jobs/s | **1,702 jobs/s** |
| Throughput, 8 workers × 4 threads | 1,568 jobs/s | **2,402 jobs/s** |
| Pickup latency, idle worker, p50 / p99 | 8.9 / 10.9 ms (LISTEN/NOTIFY)<br>517 / 999 ms (polling only) | **4.6 / 5.4 ms** |
| A `kill -9`ed worker's job runs again after | **31 s** (default lease 30 s)<br>**6 s** (lease 5 s) | not within 120 s (default visibility timeout 3,600 s)<br>103 s (visibility timeout 30 s) |
| A healthy 45 s job, lease or visibility timeout shorter | ran once (heartbeats keep the lease) | ran once |

**What this says:**

- **Redis is faster at raw throughput**, by about 1.5× at 8 workers, and has half the pickup latency. Every PGQueue enqueue, claim and finish is a durable Postgres commit, flushed to disk before it returns; Redis by default doesn't flush on each write. If you need thousands of jobs per second, use Celery.
- **PGQueue recovers from crashes in one lease.** With Redis, a job held by a killed worker waits for the visibility timeout, which is an hour by default. Lowering it doesn't help much: Redis only checks for expired messages now and then (hence 103 s, not 30 s), and Celery's docs warn that a task running longer than the timeout is redelivered while it's still running. PGQueue's lease is renewed by heartbeats, so it can be short however long the job runs.
- **One fewer system.** No broker to run, monitor or back up, and enqueueing is part of your database transaction: a job is never sent for a row that was rolled back.

Hardware as in the chaos test, with other containers running on the laptop, so expect ±10% between runs. Pickup latency is timed from just before `enqueue()` to the moment the task starts. Throughput is timed from the first job finished to the last, so worker start-up doesn't count.

```bash
docker compose --profile bench up -d   # adds Redis on 127.0.0.1:6381
uv run --group bench python bench/run.py            # all measures, ~10 minutes
uv run --group bench python bench/run.py latency    # or enqueue, throughput, recovery
```

## How it works

- **Claiming:** workers take jobs with `SELECT … FOR UPDATE SKIP LOCKED`, so many workers can pull from one table without blocking each other or taking the same job.
- **Leases and heartbeats:** a claimed job is leased to its worker for 30 s, and a heartbeat renews the lease every 10 s. If a worker dies, its leases expire, and a reaper running inside every worker puts the jobs back in the queue.
- **Fencing:** the attempt number works as a fencing token. Every write that finishes a job checks it, so a worker that froze and lost its lease can't overwrite the newer attempt's result.
- **Delivery:** at-least-once. A job can run again after a crash, so tasks should be idempotent. Idempotency keys stop duplicate *enqueues*. Inside a task, `current_job().attempts` says which attempt this is.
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
