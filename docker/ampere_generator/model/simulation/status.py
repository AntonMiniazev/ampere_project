"""Project order status events from business-date timelines."""

from collections.abc import Mapping
from datetime import date, datetime, time, timedelta

import polars as pl

from ampere_generator.domain.schemas import ORDER_STATUS_EVENTS_SCHEMA, empty_order_status_events

STATUS_STAGES = (
    ("created", "arrival_at"),
    ("packing", "packing_at"),
    ("on delivery", "picked_up_at"),
    ("delivered", "delivered_at"),
)


def build_order_status_events(
    orders: pl.DataFrame,
    *,
    day: date,
    status_ids: Mapping[str, int],
) -> pl.DataFrame:
    """Project new order status events within one business date.

    Resolve the caller's status IDs into lifecycle order and validate the
    candidate timeline against the latest published status. Require each
    predecessor to have occurred today or already been published, then return
    typed rows ordered by timestamp, reference, and lifecycle stage.

    Args:
        orders: Order candidates with milestone timestamps and existing status
            evidence.
        day: Business date whose events are emitted.
        status_ids: Source IDs keyed by lifecycle status name.

    Returns:
        Typed frame of new created, packing, on-delivery, and delivered events.

    Raises:
        ValueError: Stored status evidence conflicts with the candidate
            timeline.
    """
    ids = ordered_status_ids(status_ids)
    if orders.is_empty():
        return empty_order_status_events()

    last_id = pl.col("last_status_id")
    if orders.select((last_id.is_not_null() & ~last_id.is_in(ids)).any()).item():
        raise ValueError("Unknown published order status ID")
    orders = orders.with_columns(
        last_id.replace_strict(
            {status_id: position for position, status_id in enumerate(ids)},
            default=-1,
            return_dtype=pl.Int16,
        ).alias("published_stage")
    )
    _validate_timeline(orders)

    day_start = datetime.combine(day, time.min)
    day_end = day_start + timedelta(days=1)
    recorded_stage = pl.col("published_stage")
    # Older runs recorded pickup in tracking before it had an order status.
    published = pl.when((recorded_stage == 1) & (pl.col("picked_up_at") < day_start)).then(2).otherwise(recorded_stage)
    events = []
    predecessors_ready = pl.lit(True)
    for position, ((status, field), status_id) in enumerate(zip(STATUS_STAGES, ids, strict=True)):
        timestamp = pl.col(field)
        is_new = published < position
        occurs_today = timestamp.is_between(day_start, day_end, closed="left").fill_null(False)
        if orders.select((is_new & (timestamp < pl.col("last_status_at"))).any()).item():
            raise ValueError(f"New {status} status precedes the latest published status time")
        today = orders.filter(is_new & occurs_today)
        if today.select((~predecessors_ready).any()).item():
            raise ValueError(f"New {status} status requires its earlier stages to be published or occur today")

        events.append(
            today.select(
                "order_ref",
                pl.lit(status_id, dtype=pl.Int16).alias("order_status_id"),
                timestamp.dt.truncate("10ms").alias("status_datetime"),
                pl.lit(position).alias("stage_position"),
            )
        )
        predecessors_ready = predecessors_ready & (~is_new | occurs_today)

    return (
        pl.concat(events)
        .sort("status_datetime", "order_ref", "stage_position")
        .select(ORDER_STATUS_EVENTS_SCHEMA.names())
    )


def ordered_status_ids(status_ids: Mapping[str, int]) -> tuple[int, ...]:
    """Translate the caller's status dictionary into a tuple in lifecycle order.

    Read IDs in lifecycle order and verify
    that every ID fits Int16. Reject duplicate IDs so each stored value
    identifies exactly one stage.

    Args:
        status_ids: Source lifecycle IDs keyed by normalized status name.

    Returns:
        Tuple of IDs in lifecycle order.

    Raises:
        ValueError: A required ID is missing, out of range, or repeated.
    """
    ids = []
    for name, _ in STATUS_STAGES:
        status_id = status_ids.get(name)
        if type(status_id) is not int or not -32768 <= status_id <= 32767:
            raise ValueError(f"Order status {name!r} requires an Int16 ID")
        ids.append(status_id)
    if len(set(ids)) != len(ids):
        raise ValueError("Order status IDs must be distinct")
    return tuple(ids)


def _validate_timeline(orders: pl.DataFrame) -> None:
    """Validate the per-order timeline before projecting status events.

    Require unique non-null order references, an arrival timestamp, and paired published status and timestamp
    fields. Reject stages out of chronological order and delivery without current or published packing evidence.
    """
    order_refs = orders["order_ref"]
    if order_refs.null_count() or order_refs.n_unique() != orders.height:
        raise ValueError("Order lifecycle requires unique non-null order references")

    arrival = pl.col("arrival_at")
    packing = pl.col("packing_at")
    pickup = pl.col("picked_up_at")
    delivered = pl.col("delivered_at")
    checks = (
        (arrival.is_null(), "Order arrival time is required"),
        (
            pl.col("last_status_id").is_null() != pl.col("last_status_at").is_null(),
            "Published order status requires both an ID and a timestamp",
        ),
        (packing < arrival, "Packing cannot precede order arrival"),
        ((pickup < packing) | (pickup < arrival), "Pickup cannot precede packing or order arrival"),
        ((pl.col("published_stage") == 2) & pickup.is_null(), "An order on delivery requires its pickup time"),
        ((delivered < pickup) | (delivered.is_not_null() & pickup.is_null()), "Delivery requires a prior pickup"),
        ((delivered < packing) | (delivered < arrival), "Delivery cannot precede packing or order arrival"),
        (
            delivered.is_not_null() & packing.is_null() & (pl.col("published_stage") < 1),
            "Delivery requires a packing time or a published packing status",
        ),
    )
    violations = orders.select(check.any().alias(f"check_{i}") for i, (check, _) in enumerate(checks))
    for failed, (_, message) in zip(violations.row(0), checks, strict=True):
        if failed:
            raise ValueError(message)
