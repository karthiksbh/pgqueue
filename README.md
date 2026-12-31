# PGQueue

[![CI](https://github.com/karthiksbh/pgqueue/actions/workflows/ci.yml/badge.svg)](https://github.com/karthiksbh/pgqueue/actions/workflows/ci.yml)
![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-blue)
![Django 5.2 | 6.0 | 6.1](https://img.shields.io/badge/django-5.2%20%7C%206.0%20%7C%206.1-green)
![Postgres 14+](https://img.shields.io/badge/postgres-14%2B-336791)
[![License: MIT](https://img.shields.io/badge/license-MIT-lightgrey)](https://github.com/karthiksbh/pgqueue/blob/main/LICENSE)

Background jobs for Django that run on the Postgres you already have. No Redis, no RabbitMQ, and jobs survive worker crashes.

Most Django apps that run Celery + Redis only need a few hundred jobs a minute. That's an extra service to run and monitor, and it comes with a familiar bug: the order rolls back, but its email job is already in Redis. In PGQueue a job is just a row, so it commits or rolls back with the rest of your data.

```python
from django.db import transaction
from pgqueue.api import task


@task(queue="emails", retries=5, timeout=60)
def send_invoice(order_id: int) -> None: ...


with transaction.atomic():
    order = Order.objects.create(...)
    send_invoice.enqueue(order_id=order.pk)  # only exists if the order does

send_invoice.using(run_at=tomorrow_9am).enqueue(order_id=42)  # run later
send_invoice.using(key="invoice-42").enqueue(order_id=42)  # no duplicates per key
```

## Install

Python 3.10+, Django 5.2, 6.0 or 6.1, psycopg 3, Postgres 14+.

```bash
pip install "django-pgq[binary]"
```

Drop `[binary]` if you already install psycopg 3 yourself. (Still on psycopg2? Django supports psycopg 3 as a drop-in.)

```python
INSTALLED_APPS = [..., "pgqueue"]
```

```bash
python manage.py migrate
python manage.py pgqueue_worker --queues default,emails --concurrency 8
```

Tasks are discovered from each app's `tasks.py`, like `admin.py`. Both normal and `async def` functions work.

## Features

- Retries with exponential backoff. Jobs that run out of attempts are kept as `dead`, with the traceback, until you retry or cancel them from the admin.
- Priorities, delayed jobs, per-task timeouts and idempotency keys.
- Recurring jobs with cron expressions (`--with-scheduler`), safe to enable on every worker.
- New jobs start in ~9 ms through `LISTEN/NOTIFY`, with polling as a fallback.
- Clean shutdown on SIGTERM, survives Postgres restarts, and has a health check for Kubernetes or systemd.
- An admin page and a small read-only dashboard.
- Works as a backend for Django 6's `django.tasks`.

## How it works

Workers claim jobs with `SELECT … FOR UPDATE SKIP LOCKED`, so they never take the same job or wait on each other. Each claimed job has a 30 s lease that a heartbeat keeps renewing. If a worker dies, the lease runs out and another worker picks the job up.

The attempt number works as a fencing token: a worker that froze and lost its lease can't overwrite the result of the attempt that replaced it.

Delivery is at-least-once. A job can run twice if its worker crashes halfway through, so keep tasks idempotent (`current_job().attempts` tells you which attempt you're on). More detail is in [docs/design.md](https://github.com/karthiksbh/pgqueue/blob/main/docs/design.md).

## Does it actually hold up?

There's a chaos test for exactly this. It queues 100,000 jobs, runs 8 workers, and keeps killing them until the queue is empty:

| What kills the workers | Lost jobs | Duplicate runs of one attempt | Late writes accepted | Jobs/s |
|---|---|---|---|---|
| `kill -9` every ~1 s (188 kills) | 0 | 0 | 0 | 498 |
| SIGTERM every ~3 s | 0 | 0 | 0 | 642 |
| SIGSTOP past the lease, then resume | 0 | 0 | 0 (45 rejected) | 644 |

The same test against a k3d cluster (pod deletes, rescales, rolling deploys, process kills; 50,000 jobs) also lost nothing. A short version runs in CI on every push.

It also caught a real bug: with 100k jobs queued, claiming took 641 ms because `queue = ANY(...)` skipped the index. It's 0.9 ms now.

```bash
uv run python manage.py chaos --jobs 100000 --workers 8 --mode kill   # or term, stop
./pgqueue-k8s up && ./pgqueue-k8s chaos --jobs 50000 --mode mixed     # needs k3d
```

## Compared with Celery + Redis

Same laptop (Ryzen 5 PRO 4650U), same no-op tasks, 4 threads per worker, Celery with `acks_late`:

| | PGQueue | Celery + Redis |
|---|---|---|
| Throughput, 8 workers | 1,568 jobs/s | 2,402 jobs/s |
| Pickup latency, p50 | 8.9 ms | 4.6 ms |
| Killed worker's job runs again after | 31 s (default lease) | over 120 s (default visibility timeout is 1 h) |

Redis is faster, since every PGQueue operation is a durable Postgres commit. What you get in return is one less service, enqueues that are part of your transaction, and much faster recovery after a crash. If you need thousands of jobs per second, stick with Celery. `bench/run.py` has the full benchmark.

## Coming from Celery

| Celery | PGQueue |
|---|---|
| `@shared_task` | `@task` |
| `task.delay(42)` | `task.enqueue(42)` |
| `apply_async(countdown=60, queue="emails")` | `task.using(run_at=..., queue="emails").enqueue(...)` |
| `max_retries` | `@task(retries=5)` |
| `time_limit` | `@task(timeout=60)` |
| `transaction.on_commit(...)` | not needed |
| Celery beat | `Schedule` rows + `--with-scheduler` |
| Flower | Django admin / `/pgqueue/` dashboard |

No chains, groups or chords. Arguments and results must be JSON.

## Running it in production

- Run workers under systemd, Kubernetes or supervisord, and give them longer than `--shutdown-timeout` (30 s) to stop. For liveness, use `--health-file /tmp/pgqueue-alive` with `pgqueue_health --file /tmp/pgqueue-alive`. See [k8s/workers/worker.yaml](https://github.com/karthiksbh/pgqueue/blob/main/k8s/workers/worker.yaml).
- If you use PgBouncer in transaction mode, `LISTEN` won't work. Point workers straight at Postgres, or they'll fall back to polling. Web processes can keep using PgBouncer.
- Schedule `pgqueue.tasks.purge` to delete old finished jobs, and let autovacuum visit the table more often:
  ```sql
  ALTER TABLE pgqueue_job SET (autovacuum_vacuum_scale_factor = 0.01);
  ```
- Timeouts can't kill a Python thread. A timed-out job is failed and retried. If every thread gets stuck, the worker exits so your process manager can restart it. Give HTTP calls their own timeouts too.

**Worker flags:** `--queues`, `--concurrency` (4), `--lease` (30 s), `--shutdown-timeout` (30 s), `--poll-interval` (1 s), `--no-listen`, `--with-scheduler`, `--health-file`. Run `pgqueue_worker --help` for details.

## Limitations

- Postgres only, one database.
- Jobs run on threads, so for CPU-heavy work run more processes rather than more threads.
- Roughly 1,500 jobs/s on a laptop. Beyond that you want a broker.
- No workflows (chains, callbacks), and `django.tasks` jobs don't support timeouts.

## Other options

[Procrastinate](https://procrastinate.readthedocs.io/) is the most established Postgres queue for Python. It's async-first and has a larger community. [django-q2](https://django-q2.readthedocs.io/) can use the Django ORM as its broker. Celery is still the right call for high volume or complex workflows. PGQueue aims to be a small, plain-Django option with crash safety you can check yourself.

## Extras

**Recurring jobs:** add a `Schedule` in the admin or in code. Times are UTC, and a missed slot fires once when the scheduler comes back.

```python
Schedule.objects.create(name="purge", cron="@daily", task="pgqueue.tasks.purge", kwargs={"days": 7})
```

**Django Tasks (6.0+):**

```python
TASKS = {"default": {"BACKEND": "pgqueue.backend.PGQueueBackend", "QUEUES": ["default", "emails"]}}
```

**Dashboard:** add `path("pgqueue/", include("pgqueue.urls"))` to your URLs. It's read-only and limited to staff with `pgqueue.view_job`. The React source is in `dashboard/`, and the built files ship with the package, so you don't need Node.

## Development

```bash
docker compose up -d      # Postgres on 127.0.0.1:5434
uv sync
uv run pytest             # real Postgres, includes a short chaos run
```

MIT licensed.
