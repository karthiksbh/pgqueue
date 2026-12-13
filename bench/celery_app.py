"""The Celery side of the benchmark: the same tasks as example.shop.tasks' bench_*.

Celery runs without a result backend here, so the tasks that measure something
push it to a Redis list; PGQueue keeps its results in its own table.
"""

import os
import time

import redis
from celery import Celery

REDIS_URL = os.environ.get("BENCH_REDIS_URL", "redis://127.0.0.1:6381/0")
QUEUE = "bench"

app = Celery("bench", broker=REDIS_URL)
app.conf.update(
    task_default_queue=QUEUE,
    task_acks_late=True,  # like PGQueue: a worker that dies mid-task means the task runs again
    task_ignore_result=True,
    worker_hijack_root_logger=False,
    broker_connection_retry_on_startup=True,
)
if "BENCH_VISIBILITY_TIMEOUT" in os.environ:  # Redis' default is 3600 s
    app.conf.broker_transport_options = {
        "visibility_timeout": float(os.environ["BENCH_VISIBILITY_TIMEOUT"])
    }

store = redis.Redis.from_url(REDIS_URL)


@app.task
def noop() -> None:
    pass


@app.task
def stamp(sent: float) -> None:
    store.rpush("bench:latency", time.time() - sent)


@app.task
def slow(seconds: float) -> None:
    store.rpush("bench:started", time.time())
    time.sleep(seconds)
