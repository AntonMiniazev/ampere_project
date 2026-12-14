"""Project dated courier assignment, pickup, and delivery changes."""

from datetime import date, datetime, time, timedelta

import polars as pl

from ampere_generator.domain.changes import Mutation, Operation
from ampere_generator.domain.schemas import empty_delivery_tracking_inserts, empty_delivery_tracking_updates

ASSIGNED = "assigned"
PICKED_UP = "picked_up"
DELIVERED = "delivered"


def build_delivery_tracking(orders: pl.DataFrame, *, day: date) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Project assignment, pickup, and delivery for one business date.

    Validate the order timelines and use each published status to identify which
    milestones still need to be written. Return new assignment inserts and later
    pickup and delivery updates under the same order reference.

    Args:
        orders: Order candidates with courier and tracking milestone evidence.
        day: Business date whose tracking changes are emitted.

    Returns:
        A tuple containing new assignment rows and pickup or delivery updates.

    Raises:
        ValueError: Pickup or delivery evidence is missing its required prior
            milestone.
    """
    if orders.is_empty():
        return empty_delivery_tracking_inserts(), empty_delivery_tracking_updates()
    _validate_tracking_orders(orders)

    day_start = datetime.combine(day, time.min)
    day_end = day_start + timedelta(days=1)
    assigned_at, pickup_at, delivered_at = (pl.col(name) for name in ("assigned_at", "picked_up_at", "delivered_at"))
    published = pl.col("published_status")
    assigned_today = assigned_at.is_between(day_start, day_end, closed="left").fill_null(False)
    pickup_today = pickup_at.is_between(day_start, day_end, closed="left").fill_null(False)
    delivery_today = delivered_at.is_between(day_start, day_end, closed="left").fill_null(False)

    assignments = orders.filter(published.is_null() & assigned_today)
    pickups = orders.filter(pickup_today & (published.is_null() | (published == ASSIGNED)))
    deliveries = orders.filter(delivery_today & (published != DELIVERED).fill_null(True))
    if pickups.filter(published.is_null() & ~assigned_today).height:
        raise ValueError("Today's pickup requires an assignment today or an existing tracking row")
    if deliveries.filter(~((published == PICKED_UP).fill_null(False) | pickup_today)).height:
        raise ValueError("Today's delivery requires a published pickup or a pickup today")

    inserts = _tracking_rows(assignments, ASSIGNED)
    updates = pl.concat([_tracking_rows(pickups, PICKED_UP), _tracking_rows(deliveries, DELIVERED)])
    return inserts, updates


def delivery_tracking_mutations(inserts: pl.DataFrame, updates: pl.DataFrame) -> list[Mutation]:
    """Build the ordered persistence operations for delivery tracking.

    Wrap new assignments as inserts and split the update frame into pickup and
    delivery mutations. Return only populated operations in lifecycle order so
    each update can find its expected prior state.

    Args:
        inserts: New courier assignment rows.
        updates: Tracking rows advancing to pickup or delivery.

    Returns:
        Nonempty tracking mutations in assignment, pickup, and delivery order.
    """
    return [
        Mutation("delivery_tracking", operation, rows)
        for operation, rows in (
            (Operation.INSERT, inserts),
            (Operation.UPDATE, updates.filter(pl.col("status") == PICKED_UP)),
            (Operation.UPDATE, updates.filter(pl.col("status") == DELIVERED)),
        )
        if not rows.is_empty()
    ]


def _tracking_rows(orders: pl.DataFrame, status: str) -> pl.DataFrame:
    """Shape milestone rows for one tracking status.

    Select the order and courier references, then truncate timestamps to the
    declared storage precision. Include only the times known at that milestone
    so the assignment and pickup row images contain no future delivery time.

    Args:
        orders: Orders with the applicable courier and milestone evidence.
        status: Tracking state selected for the output rows.

    Returns:
        Typed tracking frame for the requested milestone.
    """
    no_event = pl.lit(None, dtype=pl.Datetime("us"))
    pickup = no_event if status == ASSIGNED else pl.col("picked_up_at").dt.truncate("10ms")
    delivery = pl.col("delivered_at").dt.truncate("10ms") if status == DELIVERED else no_event
    return orders.select(
        "order_ref",
        "courier_id",
        pl.lit(status).alias("status"),
        pl.col("assigned_at").dt.truncate("10ms"),
        pickup.alias("picked_up_at"),
        delivery.alias("delivered_at"),
    )


def _validate_tracking_orders(orders: pl.DataFrame) -> None:
    """Check timeline consistency for one tracking candidate per order.

    Require courier and assignment fields to appear together, and validate known milestone times against
    arrival, packing, and one another. Require published pickups and deliveries to retain their recorded
    timestamps before projecting further updates.
    """
    refs = orders["order_ref"]
    if refs.null_count() or refs.n_unique() != orders.height:
        raise ValueError("Tracking orders require unique non-null order references")
    arrival = pl.col("arrival_at")
    assigned = pl.col("assigned_at")
    pickup = pl.col("picked_up_at")
    delivery = pl.col("delivered_at")
    published = pl.col("published_status")
    checks = (
        (arrival.is_null(), "Tracking orders require an arrival time"),
        (
            published.is_not_null() & ~published.is_in([ASSIGNED, PICKED_UP, DELIVERED]),
            "Unknown published tracking status",
        ),
        (pl.col("courier_id").is_null() != assigned.is_null(), "Assignment requires both a courier and a timestamp"),
        (
            assigned.is_null() & (published.is_not_null() | pickup.is_not_null() | delivery.is_not_null()),
            "Tracking milestones require an assignment",
        ),
        (assigned < arrival, "Assignment cannot precede order arrival"),
        (
            (pickup < assigned) | (pickup < pl.col("packing_at")),
            "Pickup cannot precede courier assignment or packing",
        ),
        (published.is_in([PICKED_UP, DELIVERED]) & pickup.is_null(), "A published pickup requires its timestamp"),
        ((published == DELIVERED) & delivery.is_null(), "A published delivery requires its timestamp"),
        (delivery.is_not_null() & pickup.is_null(), "Delivery requires an actual pickup time"),
        (delivery < pickup, "Delivery cannot precede pickup"),
    )
    violations = orders.select(check.any().alias(f"check_{index}") for index, (check, _) in enumerate(checks))
    for failed, (_, message) in zip(violations.row(0), checks, strict=True):
        if failed:
            raise ValueError(message)
