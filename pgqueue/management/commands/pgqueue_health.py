"""Checks that a worker is alive: python manage.py pgqueue_health --file /tmp/pgqueue-alive

For a Kubernetes liveness probe. The worker (started with --health-file) touches
the file on every pass of its main loop, at least once per poll interval, except
while a thread is stuck in a job that outran its timeout. If the file is older
than --max-age, the loop is stuck (a deadlock, a frozen process) or a thread is,
and the command exits 1, so the orchestrator restarts the worker. It never
queries the database: a database outage isn't something a restart fixes.
"""

import time
from argparse import ArgumentParser
from pathlib import Path
from typing import Any

from django.core.management.base import BaseCommand, CommandError


class Command(BaseCommand):
    help = "Exit 1 unless the worker touched its health file within --max-age seconds."
    requires_system_checks = []  # a probe runs every few seconds; keep it cheap

    def add_arguments(self, parser: ArgumentParser) -> None:
        parser.add_argument("--file", type=Path, required=True, help="the worker's --health-file")
        parser.add_argument("--max-age", type=float, default=30, help="seconds")

    def handle(self, *args: Any, **opts: Any) -> None:
        try:
            age = time.time() - opts["file"].stat().st_mtime
        except FileNotFoundError:
            raise CommandError(f"{opts['file']} doesn't exist: the worker hasn't started") from None
        if age > (limit := opts["max_age"]):
            raise CommandError(f"worker stuck: last loop {age:.0f}s ago (max {limit:.0f}s)")
        self.stdout.write(f"ok: last loop {age:.1f}s ago")
