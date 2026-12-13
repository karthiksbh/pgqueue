"""Retry delays: exponential backoff with jitter. Pure functions."""

import datetime as dt
import random
from collections.abc import Callable


def retry_delay(
    attempt: int,
    *,
    base: dt.timedelta = dt.timedelta(seconds=2),
    cap: dt.timedelta = dt.timedelta(hours=1),
    jitter: float = 0.25,
    rand: Callable[[], float] = random.random,
) -> dt.timedelta:
    """Returns how long to wait before retrying after `attempt` failed.

    Doubles each attempt (2s, 4s, 8s, ...) up to `cap`, then spreads it by
    ±`jitter` so jobs that failed together don't all retry in the same instant.

    Args:
        attempt: The attempt that just failed, starting at 1.
        base: Delay after the first failure.
        cap: Longest delay.
        jitter: Fraction of the delay to randomise, 0..1.
        rand: Source of randomness in [0, 1); tests pass a fixed one.
    """
    delay = min(cap, base * 2 ** max(attempt - 1, 0))
    return delay * (1 + jitter * (2 * rand() - 1))
