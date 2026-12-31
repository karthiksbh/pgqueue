# PGQueue design notes

Why each part works the way it does. Kept up to date as the code changes.

## Guarantees

- **No job is lost.** A job leaves the table only by finishing; a dead worker's jobs come back when their lease expires.
- **At-least-once execution.** A job can run more than once (e.g. its worker died after doing the work but before recording success). Tasks should be idempotent; the example's `send_invoice` uses a unique `Invoice.order` so re-runs are harmless.
- **No stale overwrites (fencing).** Only the worker holding the lease for the *current* attempt can finish a job.
- **Transactional enqueue.** `enqueue()` is an INSERT in the caller's transaction: the job exists exactly when your data does.

## The job lifecycle

```
            enqueue                claim (SKIP LOCKED)           complete
  (new) ──────────────► queued ─────────────────────► running ───────────► succeeded
                          ▲  ▲                          │  │
          fail, retries   │  │  lease expired (reaper)  │  │ fail, out of attempts
          left (backoff)  │  └──────────────────────────┘  │ or lease expired on last attempt
                          └─────────────────────────────────┤
                                       release (shutdown)   ▼
                                                           dead ──(admin: retry/cancel)
```

## Decisions

### Claiming: `FOR UPDATE SKIP LOCKED`
`claim()` selects ready rows in priority order with `FOR UPDATE SKIP LOCKED` and flips them to `running` in one statement. Concurrent workers lock different rows and never wait on each other. A plain `UPDATE … WHERE status='queued' LIMIT n` would make workers queue up behind each other's row locks; `SELECT` then `UPDATE` without locking would let two workers claim the same row. Test: 16 threads × 1,000 jobs, each claimed exactly once.

### Leases and heartbeats instead of "visibility timeouts"
A claimed job is leased (default 30 s); the worker's heartbeat thread extends leases every `lease / 3`. If the worker dies, the lease runs out and any worker's reaper requeues the job. So a crashed worker's jobs are retried within about one lease length. Compare Celery with Redis and `acks_late`, where an unacknowledged task is redelivered only after the broker's visibility timeout (1 hour by default).

### Fencing with the attempt number
A worker can freeze (GC pause, overloaded host), lose its lease, and wake up after the job was re-claimed by someone else. Every finishing update is conditional on `(status='running', lease_owner=me, attempts=my_attempt)`. Zero rows updated means "you lost it", so the late result is discarded and logged. The attempt counter is the fencing token; the owner check alone isn't enough, because the same worker can re-claim the job.

### The database clock, and `clock_timestamp()` not `now()`
- Lease expiry is compared and set using Postgres' clock, never the worker's, so clock skew between machines can't expire healthy leases.
- *Found while testing:* Postgres `now()` is the **transaction start time**. A job enqueued in a long transaction gets a `run_at` that later readers using `now()` would treat inconsistently, and the claim query inside a test transaction couldn't see jobs created a moment earlier. `clock_timestamp()` is the real current time, so `pgqueue.db.DbNow` uses it everywhere, and `run_at` defaults to it in the database (`db_default`).

### Indexes
- `pgqueue_ready (queue, priority DESC, run_at, id) WHERE status='queued'`: a partial index matching the claim query's filter and order exactly, and staying small however many finished jobs the table holds.
- `pgqueue_leases (lease_expires) WHERE status='running'`: for the reaper.
- Unique `(idempotency_key) WHERE key IS NOT NULL AND status IN (queued, running, succeeded)`: one live job per key; dead or cancelled jobs free the key so the work can be re-enqueued. The key is NULL (not "") when unused, because NULLs never collide.

### Idempotency keys on enqueue
Enqueueing with a key that's already live returns the existing job. The INSERT runs in a savepoint, so a duplicate doesn't abort the caller's transaction.

### Retries: exponential backoff with jitter
2 s, 4 s, 8 s … capped at 1 h, each ±25%, so jobs that failed together (e.g. a downstream outage) don't retry in lockstep. After `retries + 1` attempts the job goes `dead`, keeping the traceback in `last_error`.

### Worker: threads, batching, graceful shutdown
- One process, N job threads, each with its own DB connection (closed when the thread exits). It claims only as many jobs as it has free threads, so a worker never holds jobs it can't start.
- The main loop sleeps until a thread frees up, a job is enqueued (`LISTEN/NOTIFY`, below) or `poll_interval` passes.
- **Dropped connections** (a Postgres restart, an idle timeout) don't kill threads: each catches Django's `OperationalError`/`InterfaceError`, closes its connection and reconnects on the next query. Recording a result is retried up to three times, which is safe because finishing writes are conditional; if it still fails, the job's lease expires and it runs again (at-least-once).
- **SIGTERM / first Ctrl+C:** stop claiming, wait up to `shutdown_timeout` for running jobs, then `release()` the rest (back to `queued` *without* using an attempt; a shutdown isn't a failure). An abandoned thread that finishes later is rejected by fencing.
- **A second Ctrl+C forces an exit; repeated SIGTERMs don't.** *Found while testing:* `uv run` forwards SIGTERM to its child, so workers often get it twice.

### Results must be JSON
Arguments are checked at enqueue time and return values after running, so a bad value fails loudly at the source rather than as a corrupt row.

### Instant pickup: `LISTEN/NOTIFY`, with polling as the safety net
`enqueue()` runs `pg_notify('pgqueue', <queue>)` after its INSERT. Postgres delivers a notification only when the transaction commits (and merges repeats within one transaction), so a worker is never woken for a job that was rolled back. Each worker has a listener thread on its own autocommit connection; a notification for one of its queues sets the same `Event` a freed thread does.

Notifications are a latency optimisation, never a correctness mechanism: they are lost while a listener is reconnecting, and nothing is sent when a scheduled `run_at` or a retry's backoff comes due. Polling every `poll_interval` still finds all of those. After (re)connecting, the listener wakes the loop once to catch anything it missed.

Measured on a laptop (100 jobs enqueued at random intervals, `poll_interval=1s`): pickup latency **p50 6 ms, p99 10 ms** with `LISTEN`, against **p50 582 ms, p99 999 ms** polling alone.

*Found in review while adding it:* the loop used to `clear()` the wake-up `Event` after waiting. A notification arriving between the wait returning and the `clear()` was lost, and its job waited a full poll interval. The loop now clears *before* claiming, so a wake-up during a claim cuts the next wait short.

### Priorities, queues and scheduled jobs
- Priority is -100..100, the same as Django Tasks. The claim orders by `priority DESC, run_at, id`, which the `pgqueue_ready` index serves directly. A worker claims only as many jobs as it has free threads, so a high-priority job enqueued behind a backlog is the next one started.
- **Per-queue configuration is per-worker:** run a worker per queue (or group of queues) with its own `--concurrency`, e.g. `--queues emails --concurrency 2` and `--queues default --concurrency 8`. A slow queue then can't starve the others, without per-queue limits inside one claim (which `SKIP LOCKED` with a single `LIMIT` can't express).
- `run_at` jobs stay invisible to the claim until their time; polling picks them up within one `poll_interval`.

### Recurring jobs without leader election
`Schedule` rows hold a cron expression (UTC; parsed by `pgqueue.cron`, no dependency). Every scheduler (`pgqueue_scheduler`, or `pgqueue_worker --with-scheduler`) checks each schedule every few seconds, works out the latest slot that has passed, and in **one transaction**:
1. runs `UPDATE pgqueue_schedule SET last_fired = slot WHERE id = … AND (last_fired IS NULL OR last_fired < slot)`;
2. if that updated a row, enqueues the task with idempotency key `schedule:<name>:<slot>`.

Two schedulers racing for a slot both reach the UPDATE; the second blocks on the row lock, and under READ COMMITTED Postgres re-checks the `WHERE` once the first commits, finds `last_fired = slot`, and updates nothing. The idempotency key is a second line of defence. Test: 8 schedulers start together; one job is enqueued.

*Trade-off against advisory-lock leadership:* a leader (`pg_try_advisory_lock`) would fire everything from one process, but then needs failover when the leader dies and care with connection poolers, which don't keep session-level locks. Making each fire idempotent means any number of schedulers is correct and none is special; the cost is that every scheduler reads the schedule table each tick, which is tiny.

A scheduler that was down for hours fires each schedule **once**, for the latest missed slot, not once per missed slot: a backlog of identical runs is rarely what anyone wants. A schedule whose task no longer exists logs an error and skips the slot rather than retrying every tick.

### Keeping the table small
`pgqueue.tasks.purge(days=7)` deletes succeeded and cancelled jobs older than `days`, in batches of 5,000 so no statement holds many locks or runs long. Dead jobs stay until someone retries or cancels them. Schedule it like any task: `Schedule(name="pgqueue-purge", cron="@daily", task="pgqueue.tasks.purge")`. A partial index on `finished_at WHERE status IN ('succeeded','cancelled')` keeps it from scanning the whole table. A purged job no longer reserves its idempotency key, so the retention period is also the dedup window for finished work.

Why it matters: every claim and finish is an UPDATE, and under MVCC each UPDATE leaves a dead tuple behind. A queue table churns far faster than a typical table, so:
- the partial indexes (`pgqueue_ready`, `pgqueue_leases`) only contain the few live rows, and stay small and hot however many finished jobs exist;
- autovacuum must keep up. On a busy queue, lower `autovacuum_vacuum_scale_factor` for `pgqueue_job` (e.g. `ALTER TABLE pgqueue_job SET (autovacuum_vacuum_scale_factor = 0.01)`) so it vacuums after 1% of rows change rather than the default 20%;
- purging finished jobs keeps the heap, and with it every scan and vacuum, small.

### Admin dashboard
The Job changelist shows counts per queue and status, how long the oldest ready job has waited, and a bar chart of jobs succeeded per minute over the last hour (`pgqueue.stats`, also printed by `pgqueue_stats`). Jobs are read-only: editing a row by hand would bypass fencing. Two actions, which need the `change` permission:
- **Retry** (dead or cancelled → queued): grants a fresh set of attempts by raising `max_attempts`, rather than resetting `attempts`, because `attempts` is the fencing token and must only grow. A job is skipped if a newer live job has taken its idempotency key.
- **Cancel** (queued or dead → cancelled). Running jobs can't be cancelled; the code is already executing.

## Chaos test

`python manage.py chaos` (in the example app) is the end-to-end proof. It bulk-enqueues N jobs, runs real worker processes, and keeps hitting a random one until the queue drains:

- `--mode kill`: `kill -9`, then a replacement starts. No `finally`, no release; leases and the reaper are the only recovery.
- `--mode term`: SIGTERM, the graceful stop a deploy sends.
- `--mode stop`: SIGSTOP for longer than the lease, then SIGCONT. The frozen worker wakes up holding jobs another worker has since taken over, and tries to finish them. This is the case fencing exists for.

Each job (`chaos_job`) writes a `ChaosExecution` row (job, attempt, pid) and its `ChaosEffect` (unique per job) in one transaction, then sleeps 5–50 ms so kills often land between "effect applied" and "job marked done", the window that makes a job run twice. It returns its attempt number, read through `current_job()`.

The verifier reads the database afterwards:

| Check | What it proves |
|---|---|
| every job `succeeded`, effects = jobs | nothing lost |
| no `(job, attempt)` executed twice | `SKIP LOCKED` never handed one attempt to two workers |
| every stored result's attempt = the job's `attempts` | fencing: a stale worker never overwrote a newer attempt |
| re-runs ≤ hits × threads per worker; 0 for SIGTERM | re-runs come only from crashes, and graceful stops lose nothing |

Effects being exactly-once is the task's job (an idempotent write), not the queue's. What the queue guarantees is that every job runs to completion at least once and that re-runs are bounded and explained, which is what the checks measure. A short run of `kill` and `term` modes is part of the test suite, so CI runs it on every push.

## Django Tasks backend
`pgqueue.backend.PGQueueBackend` makes code written with `django.tasks` (Django 6.0) run on PGQueue:

```python
TASKS = {"default": {"BACKEND": "pgqueue.backend.PGQueueBackend", "QUEUES": ["default", "emails"]}}
```

- `enqueue()` builds an unregistered `pgqueue.api.Task` around the Django task's function and enqueues it, so it shares the native path: transactional INSERT, NOTIFY, JSON checks. The job's `task` is the function's dotted path.
- The worker looks a job up in PGQueue's registry first, then imports the dotted path and accepts it only if it is a `django.tasks.Task`. Context-taking tasks get a `TaskContext`, and async tasks run through `Task.call` (`async_to_sync`).
- Supports `run_after`, priority, async tasks and `get_result()`. Statuses map queued → `READY`, running → `RUNNING`, succeeded → `SUCCESSFUL`, dead or cancelled → `FAILED`; the exception class comes from the last line of the stored traceback.
- Django tasks don't retry by default (`OPTIONS: {"RETRIES": n}` changes that), matching Django's model where `FAILED` is final.
- Not supported: Django's task signals, and `worker_ids` (PGQueue doesn't record who ran each attempt, so it holds one placeholder per attempt).

## Bugs the tests found
| Bug | Cause | Fix |
|---|---|---|
| Jobs created in a test weren't claimable | `now()` is the transaction start time | `clock_timestamp()` everywhere |
| Claimed jobs had `args` as a JSON *string* | Building models from a raw cursor skips Django's field converters | `Job.objects.raw(...)` |
| Healthy workers logged "lost leases" | Jobs finishing between the heartbeat's snapshot and its update looked lost | Only report ids still in flight |
| Graceful stop became a forced exit | `uv run` delivers SIGTERM twice | Only a repeated SIGINT forces |
| A job enqueued during a claim could wait a full poll interval | The wake-up `Event` was cleared after waiting, discarding a set that landed in between | Clear before claiming |
| `purge` stopped after the first batch | It read `cursor.rowcount` after the cursor had closed | Read the count inside the `with` block |
| After a Postgres restart, the heartbeat and job threads died and the main loop crashed | Django doesn't reconnect a broken connection outside the request cycle, so every later query raised | Catch connection errors, close the connection and carry on; retry recording results |

## Lessons from the chaos test
| Bug | Cause | Fix |
|---|---|---|
| With 100k jobs queued, each claim took ~640 ms and the queue crawled | `queue = ANY(%s)` can't use the `pgqueue_ready` index for `ORDER BY`, so Postgres seq-scanned and sorted every ready job (spilling to disk) on every claim. Tests only ever queued a handful of jobs | One index scan per queue (`unnest` + `LATERAL ... LIMIT n`), then the best `n` across queues: 0.9 ms. A test checks the plan uses the index |

## Benchmarks against Celery + Redis

`bench/run.py` runs the same no-op tasks on both queues; the numbers are in the README. What they taught:

- **Throughput is bounded by commits, not queries.** A `SELECT 1` takes 0.16 ms, but an enqueue takes ~2.5 ms and a claim ~3 ms, because each one waits for a durable commit (WAL flush). Putting the INSERT and its NOTIFY in one transaction didn't help: the round trips it saves are cheap; the flush is what costs. Redis doesn't flush on every write, so it wins by ~1.5× at 8 workers. Batching claims (already done: one claim fills every free thread) is the lever that matters.
- **Pickup latency is two commits plus a claim.** ~9 ms p50 with LISTEN/NOTIFY against Celery's ~5 ms. Without LISTEN it's half the poll interval on average, which is why polling is only the fallback.
- **Crash recovery is where the designs differ.** Redis' visibility timeout is a fixed deadline that has to be longer than the longest task, and it's only checked periodically: with a 30 s timeout a killed worker's job still took 103 s to come back, and with the default (1 hour) it didn't come back within the 120 s we waited. A heartbeated lease can be short (5 s gave a 6 s recovery) without ever expiring under a healthy long job.


## Kubernetes

`k8s/` runs the queue on a local k3d cluster; `./pgqueue-k8s up` builds and deploys it, `./pgqueue-k8s chaos` runs the chaos test against the pods.

| Piece | Why |
|---|---|
| Postgres `StatefulSet` + volume | The only dependency; a stable name (`postgres`) and data that survives pod restarts |
| `migrate` `Job`, workers applied after it completes | Migrations run once per deploy, never racing in every pod |
| Worker `Deployment`, `maxUnavailable: 0` | Rolling deploys add a pod before stopping one |
| `terminationGracePeriodSeconds` 40 > `--shutdown-timeout` 30 | SIGTERM on deploys and scale-downs: jobs finish or are released before SIGKILL |
| Liveness probe `pgqueue_health` | A stuck main loop (not just a dead process) gets the pod restarted; no readiness probe, since workers take no traffic |
| CPU request, no CPU limit; memory limit | Limits throttle bursts for nothing; memory is the resource that must be capped |

**What the cluster taught:**
- **A force delete isn't a crash.** `kubectl delete pod --force --grace-period=0` still makes the kubelet send SIGTERM and wait a moment, so workers shut down cleanly: 8 force-deletes caused 0 re-runs. A real crash had to be simulated by SIGKILLing the process from the node (as an OOM kill would).
- **Killing a container repeatedly idles it.** Kubernetes restarts a crashing container with growing delays (CrashLoopBackOff: 10 s, 20 s, 40 s… up to 5 min). Killing workers every few seconds left both pods waiting and the queue stalled. The chaos test therefore removes a killed pod, so the Deployment replaces it with a fresh one, as happens when a crashed pod is rescheduled.
- **A frozen worker takes detection time plus the grace period to replace:** ~55 s for the probe to fail (30 s max age + 3 failures 10 s apart), then 40 s, because a stopped process can't act on SIGTERM. Shorter `--max-age` and probe periods trade false restarts for faster recovery.
