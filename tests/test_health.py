"""Week 3: the pgqueue_health liveness check (no database needed)."""

import os
import time
from pathlib import Path

import pytest
from django.core.management import CommandError, call_command


def test_fresh_file_is_healthy(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    health = tmp_path / "alive"
    health.touch()

    call_command("pgqueue_health", file=health, max_age=30)

    assert capsys.readouterr().out.startswith("ok")


def test_stale_file_means_stuck(tmp_path: Path) -> None:
    health = tmp_path / "alive"
    health.touch()
    an_hour_ago = time.time() - 3600
    os.utime(health, (an_hour_ago, an_hour_ago))

    with pytest.raises(CommandError, match="stuck"):
        call_command("pgqueue_health", file=health, max_age=30)


def test_missing_file_means_not_started(tmp_path: Path) -> None:
    with pytest.raises(CommandError, match="hasn't started"):
        call_command("pgqueue_health", file=tmp_path / "alive")
