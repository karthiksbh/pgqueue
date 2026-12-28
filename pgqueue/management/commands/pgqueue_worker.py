"""Runs a PGQueue worker: python manage.py pgqueue_worker --queues default,emails"""

import datetime as dt
import signal
import sys
from argparse import ArgumentParser
from pathlib import Path
from types import FrameType
from typing import Any

from django.core.management.base import BaseCommand

from pgqueue.worker import Worker, WorkerConfig


class Command(BaseCommand):
    help = "Run a worker. SIGTERM or Ctrl+C stops it gracefully; press Ctrl+C again to force."

    def add_arguments(self, parser: ArgumentParser) -> None:
        parser.add_argument("--queues", default="default", help="comma-separated")
        parser.add_argument("--concurrency", type=int, default=4)
        parser.add_argument("--lease", type=float, default=30, help="seconds")
        parser.add_argument("--shutdown-timeout", type=float, default=30, help="seconds")
        parser.add_argument("--poll-interval", type=float, default=1, help="seconds")
        parser.add_argument(
            "--no-listen", action="store_true", help="poll only; don't LISTEN for new jobs"
        )
        parser.add_argument(
            "--with-scheduler", action="store_true", help="also fire recurring schedules"
        )
        parser.add_argument(
            "--health-file", type=Path, help="touch this file on every loop (for pgqueue_health)"
        )

    def handle(self, *args: Any, **opts: Any) -> None:
        config = WorkerConfig(
            queues=tuple(q.strip() for q in opts["queues"].split(",") if q.strip()),
            concurrency=opts["concurrency"],
            lease=dt.timedelta(seconds=opts["lease"]),
            shutdown_timeout=opts["shutdown_timeout"],
            poll_interval=opts["poll_interval"],
            listen=not opts["no_listen"],
            run_scheduler=opts["with_scheduler"],
            health_file=opts["health_file"],
        )
        worker = Worker(config)
        signals: set[int] = set()

        def on_signal(signum: int, frame: FrameType | None) -> None:
            # A second Ctrl+C forces an exit. A repeated SIGTERM doesn't: process
            # managers (and `uv run`) may deliver it more than once.
            if signum == signal.SIGINT and signal.SIGINT in signals:
                self.stderr.write("Forced exit; unfinished jobs retry when their lease expires.")
                sys.exit(1)
            first = not signals
            signals.add(signum)  # before printing: a second signal can arrive mid-print
            if first:
                timeout = config.shutdown_timeout
                self.stdout.write(f"Stopping (waiting up to {timeout:.0f}s for running jobs)…")
            worker.stop()

        signal.signal(signal.SIGTERM, on_signal)
        signal.signal(signal.SIGINT, on_signal)
        worker.run()
        if worker.all_stuck:
            # Threads can't be killed, so only a new process gets them back.
            self.stderr.write("Every thread is stuck in a timed-out job; exiting to be restarted.")
            sys.exit(1)
