from datetime import date, datetime

import polars as pl
from polars.testing import assert_frame_equal

from ampere_generator.domain.schemas import ORDER_LIFECYCLE_SCHEMA, ORDER_STATUS_EVENTS_SCHEMA
from ampere_generator.simulation.status import build_order_status_events


STATUS_IDS = {"created": 7, "packing": 2, "on delivery": 5, "delivered": 9}
ARRIVAL = datetime(2026, 1, 2, 23, 59, 59, 991000)
PACKING = datetime(2026, 1, 2, 23, 59, 59, 998000)
PUBLISHED_PACKING = datetime(2026, 1, 2, 23, 59, 59, 990000)
DELIVERY = datetime(2026, 1, 3)


def test_status_events_keep_lifecycle_order_at_storage_precision():
    """Order equal-time stages and exclude delivery at the next midnight."""
    orders = pl.DataFrame(
        [(-1, ARRIVAL, PACKING, DELIVERY, DELIVERY, None, None)],
        schema=ORDER_LIFECYCLE_SCHEMA,
        orient="row",
    )

    actual = build_order_status_events(orders, day=date(2026, 1, 2), status_ids=STATUS_IDS)

    expected = pl.DataFrame(
        [(-1, 7, PUBLISHED_PACKING), (-1, 2, PUBLISHED_PACKING)],
        schema=ORDER_STATUS_EVENTS_SCHEMA,
        orient="row",
    )
    assert_frame_equal(actual, expected)


def test_status_events_emit_only_new_stages_for_existing_orders():
    """Allow a legacy pickup to proceed to delivery and type empty frames."""
    orders = pl.DataFrame(
        [(-1, ARRIVAL, PACKING, PACKING, DELIVERY, 2, PUBLISHED_PACKING)],
        schema=ORDER_LIFECYCLE_SCHEMA,
        orient="row",
    )
    day = date(2026, 1, 3)

    actual = build_order_status_events(orders, day=day, status_ids=STATUS_IDS)
    empty = build_order_status_events(orders.clear(), day=day, status_ids=STATUS_IDS)

    expected = pl.DataFrame([(-1, 9, DELIVERY)], schema=ORDER_STATUS_EVENTS_SCHEMA, orient="row")
    assert_frame_equal(actual, expected)
    assert empty.is_empty() and empty.schema == ORDER_STATUS_EVENTS_SCHEMA
