"""Carry unfinished orders and unsettled payments to the next day."""

from collections.abc import Mapping

import polars as pl

from ampere_generator.domain.schemas import OPEN_ORDERS_SCHEMA, PENDING_PAYMENTS_SCHEMA
from ampere_generator.simulation.status import ordered_status_ids
from ampere_generator.simulation.tracking import PICKED_UP


def carry_open_orders(
    candidates: pl.DataFrame,
    status_events: pl.DataFrame,
    tracking_inserts: pl.DataFrame,
    tracking_updates: pl.DataFrame,
    *,
    status_ids: Mapping[str, int],
) -> pl.DataFrame:
    """Construct the open-order frame for the next business date.

    Select each order's latest status event by timestamp and lifecycle rank,
    then join today's assignments and pickups by order_ref. Coalesce occurred
    changes with prior state, drop delivered orders, and select the typed
    carryover fields in reference order.

    Args:
        candidates: Orders considered during the date's fulfillment.
        status_events: Lifecycle status events produced for the date.
        tracking_inserts: New courier tracking rows.
        tracking_updates: Pickup and delivery updates to tracking rows.
        status_ids: Source lifecycle IDs keyed by status name.

    Returns:
        Open orders with the latest status and tracking evidence.
    """
    ids = ordered_status_ids(status_ids)
    packing_id = status_ids["packing"]
    delivered_id = status_ids["delivered"]
    stage_rank = {status_id: rank for rank, status_id in enumerate(ids)}
    latest = (
        status_events.with_columns(
            stage_rank=pl.col("order_status_id").replace_strict(stage_rank, return_dtype=pl.Int16)
        )
        .sort("status_datetime", "stage_rank")
        .group_by("order_ref")
        .agg(
            pl.col("order_status_id").last().alias("new_status_code"),
            pl.col("status_datetime").last().alias("new_status_at"),
            pl.col("status_datetime").filter(pl.col("order_status_id") == packing_id).last().alias("new_packed_at"),
        )
    )
    pickups = tracking_updates.filter(pl.col("status") == PICKED_UP).select(
        "order_ref", pl.col("picked_up_at").alias("new_picked_up_at")
    )
    assignments = tracking_inserts.select(
        "order_ref", pl.col("courier_id").alias("new_courier_id"), pl.col("assigned_at").alias("new_assigned_at")
    )
    for frame in (candidates, pickups, assignments):
        _require_unique_order_refs(frame)

    return (
        candidates.join(latest, on="order_ref", how="left")
        .join(pickups, on="order_ref", how="left")
        .join(assignments, on="order_ref", how="left")
        .with_columns(
            last_status_code=pl.coalesce("new_status_code", "last_status_code"),
            last_status_at=pl.coalesce("new_status_at", "last_status_at"),
            packed_at=pl.coalesce("new_packed_at", "packed_at"),
            picked_up_at=pl.coalesce("new_picked_up_at", "picked_up_at"),
            courier_id=pl.coalesce("new_courier_id", "courier_id"),
            assigned_at=pl.coalesce("new_assigned_at", "assigned_at"),
        )
        .filter((pl.col("last_status_code") != delivered_id).fill_null(True))
        .select(OPEN_ORDERS_SCHEMA.names())
        .sort("order_ref")
    )


def carry_pending_payments(
    pending: pl.DataFrame,
    payment_inserts: pl.DataFrame,
    payment_updates: pl.DataFrame,
    status_events: pl.DataFrame,
    *,
    delivered_status_id: int,
) -> pl.DataFrame:
    """Carry unsettled payment obligations into the next date.

    Remove payments settled today and append newly inserted unpaid payments with
    their planned dates. Join today's delivery dates to the retained rows so
    future settlement still has delivery evidence after an order leaves the
    open-order frame.

    Args:
        pending: Previously outstanding payments.
        payment_inserts: Payments created on the date.
        payment_updates: Payments settled on the date.
        status_events: Order lifecycle events produced for the date.
        delivered_status_id: Source ID of the delivered status.

    Returns:
        Typed frame of still-unpaid orders and known delivery dates.
    """
    deliveries = status_events.filter(pl.col("order_status_id") == delivered_status_id).select(
        "order_ref", pl.col("status_datetime").dt.date().alias("new_delivered_on")
    )
    for frame in (pending, payment_inserts, payment_updates, deliveries):
        _require_unique_order_refs(frame)

    if payment_inserts["order_ref"].is_in(pending["order_ref"].implode()).any():
        raise ValueError("A new payment cannot already be pending")
    paid = payment_updates.filter(pl.col("payment_status") == "paid").select("order_ref")
    retained = pending.join(paid, on="order_ref", how="anti")
    new_pending = (
        payment_inserts.filter(pl.col("payment_status") == "unpaid")
        .rename({"payment_date": "scheduled_date"})
        .with_columns(delivered_on=pl.lit(None, dtype=pl.Date))
        .select(PENDING_PAYMENTS_SCHEMA.names())
    )
    return (
        pl.concat([retained, new_pending])
        .join(deliveries, on="order_ref", how="left")
        .with_columns(delivered_on=pl.coalesce("delivered_on", "new_delivered_on"))
        .select(PENDING_PAYMENTS_SCHEMA.names())
        .sort("order_ref")
    )


def _require_unique_order_refs(frame: pl.DataFrame) -> None:
    """Check that a lifecycle frame has at most one row per order reference.

    Reject null keys or duplicate keys before using the frame in a per-order join. An empty frame passes because
    it supplies no keys to match.
    """
    refs = frame["order_ref"]
    if refs.null_count() or refs.n_unique() != frame.height:
        raise ValueError("Lifecycle state and per-order updates require unique non-null order references")
