"""PGQueue's own tasks. Schedule `purge` to keep the job table small, e.g. with a
Schedule(name="pgqueue-purge", cron="@daily", task="pgqueue.tasks.purge", kwargs={"days": 7})."""

from django.db import connection

from pgqueue.api import task

_PURGE_SQL = """
DELETE FROM pgqueue_job WHERE id IN (
    SELECT id FROM pgqueue_job
    WHERE status IN ('succeeded', 'cancelled')
      AND finished_at < clock_timestamp() - make_interval(days => %(days)s)
    LIMIT %(batch)s
)
"""


@task(retries=0)
def purge(days: int = 7, batch: int = 5000) -> int:
    """Deletes succeeded and cancelled jobs that finished more than `days` ago.

    Dead jobs are kept until someone retries or cancels them. Deleting in
    batches keeps each statement short, so it never holds many row locks or
    blocks workers for long. Note that a purged job no longer reserves its
    idempotency key.

    Returns:
        How many jobs were deleted.
    """
    deleted = 0
    while True:
        with connection.cursor() as cursor:
            cursor.execute(_PURGE_SQL, {"days": days, "batch": batch})
            count = cursor.rowcount  # read before the cursor closes
        deleted += count
        if count < batch:
            return deleted
