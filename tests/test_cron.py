"""Day 10: cron parsing and fire times (pure, no database)."""

import datetime as dt

import pytest

from pgqueue import cron


def at(text: str) -> dt.datetime:
    return dt.datetime.fromisoformat(text).replace(tzinfo=dt.timezone.utc)


@pytest.mark.parametrize(
    ("expression", "after", "expected"),
    [
        ("* * * * *", "2026-01-01 10:00:30", "2026-01-01 10:01"),  # strictly after, on the minute
        ("*/15 * * * *", "2026-01-01 10:01", "2026-01-01 10:15"),
        ("0 9 * * *", "2026-01-01 09:00", "2026-01-02 09:00"),
        ("30 8-10/2 * * *", "2026-01-01 09:00", "2026-01-01 10:30"),
        ("0 0 1 * *", "2026-01-31 12:00", "2026-02-01 00:00"),
        ("0 0 * * 1", "2026-01-01 00:00", "2026-01-05 00:00"),  # next Monday
        ("0 0 * * 7", "2026-01-01 00:00", "2026-01-04 00:00"),  # 7 is Sunday too
        ("0 0 13 * 5", "2026-02-01 00:00", "2026-02-06 00:00"),  # either day field matches
        ("0 0 29 2 *", "2026-03-01 00:00", "2028-02-29 00:00"),  # leap day
        ("0 12 31 12 *", "2026-12-31 12:00", "2027-12-31 12:00"),  # across a year end
        ("@hourly", "2026-01-01 10:59", "2026-01-01 11:00"),
        ("1,2,5 * * * *", "2026-01-01 10:02", "2026-01-01 10:05"),
    ],
)
def test_next_after(expression: str, after: str, expected: str) -> None:
    assert cron.next_after(cron.parse(expression), at(after)) == at(expected)


def test_next_after_converts_to_utc() -> None:
    ist = dt.timezone(dt.timedelta(hours=5, minutes=30))
    after = dt.datetime(2026, 1, 1, 14, 30, tzinfo=ist)  # 09:00 UTC
    assert cron.next_after(cron.parse("0 10 * * *"), after) == at("2026-01-01 10:00")


def test_latest_between_fires_a_missed_schedule_once() -> None:
    every_hour = cron.parse("@hourly")
    assert cron.latest_between(every_hour, at("2026-01-01 00:00"), at("2026-01-01 05:30")) == at(
        "2026-01-01 05:00"
    )
    assert cron.latest_between(every_hour, at("2026-01-01 05:00"), at("2026-01-01 05:59")) is None


@pytest.mark.parametrize(
    "bad", ["", "* * * *", "60 * * * *", "* * 0 * *", "*/0 * * * *", "5-1 * * * *", "x * * * *"]
)
def test_rejects_invalid_expressions(bad: str) -> None:
    with pytest.raises(cron.CronError):
        cron.parse(bad)


def test_an_expression_that_never_fires() -> None:
    with pytest.raises(cron.CronError, match="never fires"):
        cron.next_after(cron.parse("0 0 30 2 *"), at("2026-01-01 00:00"))
