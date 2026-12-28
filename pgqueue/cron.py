"""Cron expressions: parsing and finding fire times. Pure functions, all times in UTC.

Supports the standard five fields (minute hour day-of-month month day-of-week)
with `*`, lists (`1,15`), ranges (`1-5`) and steps (`*/15`, `0-30/10`), plus
@hourly, @daily, @weekly, @monthly and @yearly. Day of week runs 0-7, where
both 0 and 7 are Sunday. As in classic cron, when both day fields are
restricted a day matches if *either* does.
"""

import datetime as dt
from dataclasses import dataclass

_ALIASES = {
    "@hourly": "0 * * * *",
    "@daily": "0 0 * * *",
    "@midnight": "0 0 * * *",
    "@weekly": "0 0 * * 0",
    "@monthly": "0 0 1 * *",
    "@yearly": "0 0 1 1 *",
    "@annually": "0 0 1 1 *",
}
_RANGES = ((0, 59), (0, 23), (1, 31), (1, 12), (0, 7))
_MAX_SEARCH = dt.timedelta(days=366 * 5)  # e.g. "0 0 30 2 *" never fires


class CronError(ValueError):
    """The expression isn't valid cron, or never fires."""


@dataclass(frozen=True)
class Cron:
    """A parsed cron expression: the allowed values of each field."""

    minutes: frozenset[int]
    hours: frozenset[int]
    days: frozenset[int]
    months: frozenset[int]
    weekdays: frozenset[int]  # 0 = Sunday
    any_day: bool  # day-of-month was "*"
    any_weekday: bool  # day-of-week was "*"

    def matches_day(self, day: dt.date) -> bool:
        """Returns whether `day` satisfies the day-of-month and day-of-week fields."""
        dom = day.day in self.days
        dow = (day.weekday() + 1) % 7 in self.weekdays
        if self.any_day or self.any_weekday:
            return dom and dow
        return dom or dow


def parse(expression: str) -> Cron:
    """Parses a cron expression.

    Raises:
        CronError: It isn't five valid fields or a known @alias.
    """
    text = _ALIASES.get(expression.strip().lower(), expression)
    fields = text.split()
    if len(fields) != 5:
        raise CronError(f"expected 5 fields, got {len(fields)}: {expression!r}")
    minutes, hours, days, months, weekdays = (
        _parse_field(field, lo, hi) for field, (lo, hi) in zip(fields, _RANGES, strict=True)
    )
    if 7 in weekdays:
        weekdays = (weekdays - {7}) | {0}
    return Cron(minutes, hours, days, months, weekdays, fields[2] == "*", fields[4] == "*")


def next_after(cron: Cron, after: dt.datetime) -> dt.datetime:
    """Returns the first fire time strictly after `after`, in UTC.

    Raises:
        CronError: The expression doesn't fire within five years (e.g. Feb 30).
    """
    t = after.astimezone(dt.timezone.utc).replace(second=0, microsecond=0) + dt.timedelta(minutes=1)
    limit = t + _MAX_SEARCH
    while t < limit:
        if t.month not in cron.months:
            t = _start_of_next_month(t)
        elif not cron.matches_day(t.date()):
            t = t.replace(hour=0, minute=0) + dt.timedelta(days=1)
        elif t.hour not in cron.hours:
            t = t.replace(minute=0) + dt.timedelta(hours=1)
        elif t.minute not in cron.minutes:
            t += dt.timedelta(minutes=1)
        else:
            return t
    raise CronError("expression never fires")


def latest_between(cron: Cron, after: dt.datetime, until: dt.datetime) -> dt.datetime | None:
    """Returns the last fire time in (`after`, `until`], or None if there is none.

    A scheduler that was down for a while fires a missed schedule once, not once
    per missed slot.
    """
    fire = next_after(cron, after)
    if fire > until:
        return None
    while (following := next_after(cron, fire)) <= until:
        fire = following
    return fire


def _parse_field(field: str, lo: int, hi: int) -> frozenset[int]:
    values: set[int] = set()
    for part in field.split(","):
        spec, _, step_text = part.partition("/")
        try:
            step = int(step_text) if step_text else 1
            if spec == "*":
                start, end = lo, hi
            elif "-" in spec:
                start, end = (int(n) for n in spec.split("-", 1))
            else:
                start = int(spec)
                end = hi if step_text else start
        except ValueError:
            raise CronError(f"bad field {field!r}") from None
        if step < 1 or not lo <= start <= end <= hi:
            raise CronError(f"field {field!r} must stay within {lo}-{hi}")
        values.update(range(start, end + 1, step))
    return frozenset(values)


def _start_of_next_month(t: dt.datetime) -> dt.datetime:
    year, month = (t.year + 1, 1) if t.month == 12 else (t.year, t.month + 1)
    return t.replace(year=year, month=month, day=1, hour=0, minute=0)
