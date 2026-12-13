"""Week 4: a short chaos run on every CI build (the full run is `manage.py chaos`)."""

from pathlib import Path

import pytest
from django.core.management import call_command

pytestmark = pytest.mark.django_db(transaction=True)  # the workers are separate processes


@pytest.mark.parametrize("mode", ["kill", "term"])
def test_nothing_lost_or_doubled_when_workers_are_hit(mode: str, tmp_path: Path) -> None:
    # Raises CommandError if any check fails.
    call_command(
        "chaos", jobs=600, workers=3, concurrency=2, mode=mode, every=0.5, lease=2, out=tmp_path
    )
