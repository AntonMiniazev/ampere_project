"""Plan payment creation and settle eligible obligations."""

from datetime import date, timedelta

import polars as pl

from ampere_generator.domain.changes import Mutation, Operation, StoreDayPayments
from ampere_generator.domain.schemas import (
    EXISTING_PAYMENTS_SCHEMA,
    NEW_PAYMENT_PLANS_SCHEMA,
    PAYMENT_DELIVERY_DATES_SCHEMA,
    PAYMENT_INSERTS_SCHEMA,
    PAYMENT_UPDATES_SCHEMA,
    empty_payment_inserts,
    empty_payment_updates,
)
from ampere_generator.simulation.lifecycle import carry_pending_payments


def build_payment_plans(
    priced_orders: pl.DataFrame,
    day: date,
    *,
    method: str,
    settlement_delay_days: int,
) -> pl.DataFrame:
    """Create a payment plan for each new priced order.

    Copy the order reference and exact decimal total, and derive the planned
    date from the caller's delay. Return a typed plan frame with the supplied
    method and prepayment disabled so settlement requires delivery.

    Args:
        priced_orders: New order headers with their calculated totals.
        day: Date used to initialize payment timing.
        method: Payment method assigned to new orders.
        settlement_delay_days: Days from order creation to planned payment.

    Returns:
        Typed payment plans for the new orders.
    """
    if not isinstance(method, str) or not method.strip():
        raise ValueError("Payment method must contain text")
    if type(settlement_delay_days) is not int or settlement_delay_days < 0:
        raise ValueError("Payment settlement delay must be a nonnegative integer")
    if settlement_delay_days > (date.max - day).days:
        raise ValueError("Planned payment date exceeds the supported date range")

    planned_date = day + timedelta(days=settlement_delay_days)
    return priced_orders.select(
        "order_ref",
        pl.col("total_amount").cast(NEW_PAYMENT_PLANS_SCHEMA["amount"]).alias("amount"),
        pl.lit(method, dtype=pl.String).alias("method"),
        pl.lit(planned_date, dtype=pl.Date).alias("planned_date"),
        pl.lit(False, dtype=pl.Boolean).alias("prepay_today"),
    )


def advance_store_day_payments(
    priced_orders: pl.DataFrame,
    pending_payments: pl.DataFrame,
    status_events: pl.DataFrame,
    day: date,
    *,
    delivered_status_id: int,
    method: str,
    settlement_delay_days: int,
) -> StoreDayPayments:
    """Advance payments using priced orders and recorded status events.

    Build plans for new orders and combine today's delivered events with
    delivery dates retained in pending state. Adapt pending rows to the
    existing-payment schema and let build_payment_changes project first inserts
    and settlement updates. Use carry_pending_payments to retain any remaining
    obligations and return all three frames in StoreDayPayments.

    Args:
        priced_orders: New orders and their calculated totals.
        pending_payments: Outstanding obligations from earlier work.
        status_events: Order status events during the date.
        day: Business date being advanced.
        delivered_status_id: Source ID of the delivered status.
        method: Method assigned to new payments.
        settlement_delay_days: Days from order creation to planned payment.

    Returns:
        Payment insert and update frames plus obligations carried forward.
    """
    plans = build_payment_plans(priced_orders, day, method=method, settlement_delay_days=settlement_delay_days)
    delivered_today = status_events.filter(pl.col("order_status_id") == delivered_status_id).select(
        "order_ref", pl.col("status_datetime").dt.date().alias("delivered_on")
    )
    carried_deliveries = pending_payments.filter(pl.col("delivered_on").is_not_null()).select(
        PAYMENT_DELIVERY_DATES_SCHEMA.names()
    )
    deliveries = pl.concat([carried_deliveries, delivered_today])
    existing = pending_payments.rename({"scheduled_date": "payment_date"}).select(EXISTING_PAYMENTS_SCHEMA.names())
    inserts, updates = build_payment_changes(plans, existing, deliveries, day=day)
    return StoreDayPayments(
        payment_inserts=inserts,
        payment_updates=updates,
        pending_payments=carry_pending_payments(
            pending_payments, inserts, updates, status_events, delivered_status_id=delivered_status_id
        ),
    )


def build_payment_changes(
    plans: pl.DataFrame,
    existing: pl.DataFrame,
    deliveries: pl.DataFrame,
    *,
    day: date,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Project payment creation and settlement for one business date.

    Insert one row for each new plan without an existing payment and use its due
    date, delivery evidence, and prepayment flag to determine its initial state.
    Return separate updates for existing unpaid rows that are due and have
    delivery evidence, recording today's date for actual settlements.

    Args:
        plans: Payment plans for new orders.
        existing: Payments recorded before this work.
        deliveries: Known delivery evidence for candidate orders.
        day: Business date for payment creation or settlement.

    Returns:
        A tuple of new payment rows and settlement updates.
    """
    if plans.is_empty() and existing.is_empty():
        return empty_payment_inserts(), empty_payment_updates()
    _validate_payment_inputs(plans, existing, deliveries, day)

    # Rows without delivery evidence cannot settle unless they explicitly prepay.
    delivery_occurred = (pl.col("delivered_on") <= day).fill_null(False)
    unpaid = existing.filter(pl.col("payment_status") == "unpaid")
    eligible = unpaid.join(deliveries, on="order_ref", how="left").filter(
        (pl.col("payment_date") <= day) & delivery_occurred
    )
    updates = (
        eligible.with_columns(payment_status=pl.lit("paid"), payment_date=pl.lit(day))
        .select(PAYMENT_UPDATES_SCHEMA.names())
        .sort("order_ref")
    )

    first_payments = plans.join(existing.select("order_ref"), on="order_ref", how="anti").join(
        deliveries, on="order_ref", how="left"
    )
    settle_today = (pl.col("planned_date") <= day) & (pl.col("prepay_today") | delivery_occurred)
    new_payments = first_payments.with_columns(
        payment_status=pl.when(settle_today).then(pl.lit("paid")).otherwise(pl.lit("unpaid")),
        payment_date=pl.when(settle_today).then(pl.lit(day)).otherwise(pl.col("planned_date")),
    )
    inserts = new_payments.select(PAYMENT_INSERTS_SCHEMA.names()).sort("order_ref")
    return inserts, updates


def payment_mutations(inserts: pl.DataFrame, updates: pl.DataFrame) -> list[Mutation]:
    """Package payment changes as persistence operations for the payments table.

    Emit an insert Mutation for new rows and an update Mutation for settlements,
    in that order. Skip each operation whose frame is empty.

    Args:
        inserts: New payment rows.
        updates: Settlement updates for existing payments.

    Returns:
        Nonempty payment mutations ordered with inserts before updates.
    """
    return [
        Mutation("payments", operation, rows)
        for operation, rows in ((Operation.INSERT, inserts), (Operation.UPDATE, updates))
        if not rows.is_empty()
    ]


def _validate_payment_inputs(plans: pl.DataFrame, existing: pl.DataFrame, deliveries: pl.DataFrame, day: date) -> None:
    """Check payment plans, existing payments, and delivery evidence.

    Validate required payment fields, nonnegative amounts, nonempty methods, and
    supported existing payment statuses. Plans must be due today or later, and a
    plan marked for prepayment must be due today.

    Args:
        plans: Payment plans for new orders.
        existing: Payments recorded before this work.
        deliveries: Known delivery evidence by order reference.
        day: Business date used for payment timing validation.
    """
    for label, frame in (("Payment plans", plans), ("Existing payments", existing), ("Deliveries", deliveries)):
        refs = frame["order_ref"]
        if refs.null_count() or refs.n_unique() != frame.height:
            raise ValueError(f"{label} require unique non-null order references")

    for label, frame, required in (
        ("Payment plans", plans, ("amount", "method", "planned_date", "prepay_today")),
        ("Existing payments", existing, ("amount", "method", "payment_status", "payment_date")),
    ):
        if any(frame.select(*required).null_count().row(0)):
            raise ValueError(f"{label} require non-null values for {', '.join(required)}")
        invalid_amount_or_method = (pl.col("amount") < 0) | (pl.col("method").str.strip_chars() == "")
        if frame.select(invalid_amount_or_method.any()).item():
            raise ValueError(f"{label} require a nonnegative amount and a nonempty method")

    if not existing["payment_status"].is_in(["paid", "unpaid"]).all():
        raise ValueError("Existing payment status must be paid or unpaid")
    planned_date = pl.col("planned_date")
    invalid_date = (planned_date < day) | (pl.col("prepay_today") & (planned_date != day))
    if plans.select(invalid_date.any()).item():
        raise ValueError("Payment plans cannot be in the past, and prepayment must be planned for today")
