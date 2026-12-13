"""Fires recurring schedules: python manage.py pgqueue_scheduler

Safe to run several at once; or use `pgqueue_worker --with-scheduler` instead.
"""

import signal
import threading
from argparse import ArgumentParser
from types import FrameType
from typing import Any

from django.core.management.base import BaseCommand

from pgqueue import scheduler


class Command(BaseCommand):
    help = "Enqueue recurring schedules when they're due. SIGTERM or Ctrl+C stops it."

    def add_arguments(self, parser: ArgumentParser) -> None:
        parser.add_argument("--interval", type=float, default=5, help="seconds between checks")

    def handle(self, *args: Any, **opts: Any) -> None:
        stop = threading.Event()

        def on_signal(signum: int, frame: FrameType | None) -> None:
            stop.set()

        signal.signal(signal.SIGTERM, on_signal)
        signal.signal(signal.SIGINT, on_signal)
        self.stdout.write("Scheduler running.")
        while not stop.is_set():
            scheduler.fire_due()
            stop.wait(opts["interval"])
