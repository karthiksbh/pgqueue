"""A tiny shop: orders, and the invoices a background task sends for them."""

from django.db import models


class Order(models.Model):
    email = models.EmailField()
    total_cents = models.PositiveIntegerField()
    created_at = models.DateTimeField(auto_now_add=True)

    def __str__(self) -> str:
        return f"Order {self.pk}"


class Invoice(models.Model):
    """One per order. The unique constraint makes sending idempotent: a retried
    job finds the invoice already there instead of sending a second one."""

    order = models.OneToOneField(Order, on_delete=models.CASCADE)
    sent_at = models.DateTimeField(auto_now_add=True)

    def __str__(self) -> str:
        return f"Invoice for order {self.order_id}"


class ChaosExecution(models.Model):
    """One execution of a chaos-test job, written every time it runs, re-runs included."""

    n = models.IntegerField(db_index=True)
    attempt = models.PositiveIntegerField()
    pid = models.IntegerField()

    def __str__(self) -> str:
        return f"Chaos job {self.n} attempt {self.attempt}"


class ChaosEffect(models.Model):
    """The side effect a chaos-test job exists for. Unique per job, so applying it
    is idempotent: a re-run after a crash finds it already there."""

    n = models.IntegerField(unique=True)

    def __str__(self) -> str:
        return f"Chaos effect {self.n}"
