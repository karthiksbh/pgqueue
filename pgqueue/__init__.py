"""PGQueue: a durable job queue for Django on Postgres alone."""

from typing import Any


def __getattr__(name: str) -> Any:
    # Lazy so `import pgqueue` works before Django's app registry is ready.
    if name in ("task", "get_task", "current_job", "Task", "UnknownTask"):
        from pgqueue import api

        return getattr(api, name)
    raise AttributeError(name)
