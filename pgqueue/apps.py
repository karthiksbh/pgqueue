from django.apps import AppConfig
from django.utils.module_loading import autodiscover_modules


class PGQueueConfig(AppConfig):
    name = "pgqueue"
    verbose_name = "PGQueue"
    default_auto_field = "django.db.models.BigAutoField"

    def ready(self) -> None:
        # Import every installed app's tasks.py so workers know all @task functions.
        autodiscover_modules("tasks")
