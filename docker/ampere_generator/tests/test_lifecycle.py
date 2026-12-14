from datetime import date, datetime
from decimal import Decimal

import polars as pl
from polars.testing import assert_frame_equal

from ampere_generator.domain.schemas import (
    DELIVERY_TRACKING_INSERTS_SCHEMA,
    DELIVERY_TRACKING_UPDATES_SCHEMA,
    EXISTING_PAYMENTS_SCHEMA,
    NEW_PAYMENT_PLANS_SCHEMA,
    OPEN_ORDERS_SCHEMA,
    ORDER_STATUS_EVENTS_SCHEMA,
    PAYMENT_DELIVERY_DATES_SCHEMA,
    PAYMENT_INSERTS_SCHEMA,
    PAYMENT_UPDATES_SCHEMA,
    PENDING_PAYMENTS_SCHEMA,
)
from ampere_generator.simulation.lifecycle import carry_open_orders, carry_pending_payments
from ampere_generator.simulation.payments import build_payment_changes

STATUS_IDS = {"created": 7, "packing": 2, "on delivery": 5, "delivered": 9}
DAY = date(2026, 1, 4)
NEXT_DAY = date(2026, 1, 5)
PRIOR_DATE = date(2026, 1, 3)
PRIOR_ARRIVAL = datetime(2026, 1, 3, 21)
PRIOR_PACKING = datetime(2026, 1, 3, 21, 15)
PRIOR_ORDER = (
    100,
    PRIOR_DATE,
    PRIOR_ARRIVAL,
    2,
    Decimal("18.3400"),
    23,
    2,
    PRIOR_PACKING,
    PRIOR_PACKING,
    PRIOR_PACKING,
    None,
)


def test_open_order_state_uses_lifecycle_order_to_resolve_tied_events():
    """Prefer packing on a tie and retain unfinished tracking state."""
    arrival = datetime(2026, 1, 4, 8)
    pickup = datetime(2026, 1, 4, 8, 10)
    total = Decimal("9.0000")
    candidates = pl.DataFrame(
        [PRIOR_ORDER, (-1, DAY, arrival, 1, total, None, None, None, None, None, None)],
        schema=OPEN_ORDERS_SCHEMA,
        orient="row",
    )
    status = pl.DataFrame([(-1, 2, arrival), (-1, 7, arrival)], schema=ORDER_STATUS_EVENTS_SCHEMA, orient="row")
    tracking = pl.DataFrame(
        [(-1, 17, "assigned", arrival, None, None)],
        schema=DELIVERY_TRACKING_INSERTS_SCHEMA,
        orient="row",
    )

    actual = carry_open_orders(
        candidates,
        status,
        tracking,
        pl.DataFrame(
            [(-1, 17, "picked_up", arrival, pickup, None)], schema=DELIVERY_TRACKING_UPDATES_SCHEMA, orient="row"
        ),
        status_ids=STATUS_IDS,
    )

    expected = pl.DataFrame(
        [(-1, DAY, arrival, 1, total, 17, 2, arrival, arrival, arrival, pickup), PRIOR_ORDER],
        schema=OPEN_ORDERS_SCHEMA,
        orient="row",
    )
    assert_frame_equal(actual, expected)


def test_deferred_payment_settles_after_the_delivered_order_leaves_open_state():
    """Settle a payment from the delivery date carried into the next day."""
    candidates = pl.DataFrame([PRIOR_ORDER], schema=OPEN_ORDERS_SCHEMA, orient="row")
    status = pl.DataFrame([(100, 9, datetime(2026, 1, 4, 8, 30))], schema=ORDER_STATUS_EVENTS_SCHEMA, orient="row")
    tracking_updates = pl.DataFrame(schema=DELIVERY_TRACKING_UPDATES_SCHEMA)
    pending = pl.DataFrame(
        [(100, "card", Decimal("18.3400"), "unpaid", NEXT_DAY, None)],
        schema=PENDING_PAYMENTS_SCHEMA,
        orient="row",
    )

    open_orders = carry_open_orders(
        candidates,
        status,
        pl.DataFrame(schema=DELIVERY_TRACKING_INSERTS_SCHEMA),
        tracking_updates,
        status_ids=STATUS_IDS,
    )
    carried = carry_pending_payments(
        pending,
        pl.DataFrame(schema=PAYMENT_INSERTS_SCHEMA),
        pl.DataFrame(schema=PAYMENT_UPDATES_SCHEMA),
        status,
        delivered_status_id=9,
    )
    assert_frame_equal(open_orders, candidates.clear())
    assert_frame_equal(carried, pending.with_columns(delivered_on=pl.lit(DAY)))

    existing = carried.rename({"scheduled_date": "payment_date"}).select(EXISTING_PAYMENTS_SCHEMA.names())
    deliveries = carried.select(PAYMENT_DELIVERY_DATES_SCHEMA.names())
    inserts, updates = build_payment_changes(
        pl.DataFrame(schema=NEW_PAYMENT_PLANS_SCHEMA), existing, deliveries, day=NEXT_DAY
    )
    assert inserts.is_empty()
    assert_frame_equal(updates, pl.DataFrame([(100, "paid", NEXT_DAY)], schema=PAYMENT_UPDATES_SCHEMA, orient="row"))
    assert_frame_equal(
        carry_pending_payments(carried, inserts, updates, status.clear(), delivered_status_id=9),
        pending.clear(),
    )
