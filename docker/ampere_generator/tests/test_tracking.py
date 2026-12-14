from datetime import date, datetime

import polars as pl
from polars.testing import assert_frame_equal

from ampere_generator.domain.changes import Operation
from ampere_generator.domain.schemas import (
    DELIVERY_TRACKING_INPUT_SCHEMA,
    DELIVERY_TRACKING_INSERTS_SCHEMA,
    DELIVERY_TRACKING_UPDATES_SCHEMA,
)
from ampere_generator.simulation.tracking import build_delivery_tracking, delivery_tracking_mutations

DAY = date(2026, 1, 3)


def test_delivery_after_published_pickup_updates_the_order_once():
    """Advance an existing pickup to delivery without another insert."""
    assigned = datetime(2026, 1, 2, 21, 40)
    picked_up = datetime(2026, 1, 2, 21, 50)
    delivered = datetime(2026, 1, 3, 8, 30)
    orders = pl.DataFrame(
        [
            (
                100,
                17,
                datetime(2026, 1, 2, 21, 30),
                datetime(2026, 1, 2, 21, 45),
                assigned,
                picked_up,
                delivered,
                "picked_up",
            ),
            (101, 17, datetime(2026, 1, 2, 21, 30), None, assigned, None, None, "assigned"),
        ],
        schema=DELIVERY_TRACKING_INPUT_SCHEMA,
        orient="row",
    )

    inserts, updates = build_delivery_tracking(orders, day=DAY)

    expected = pl.DataFrame(
        [(100, 17, "delivered", assigned, picked_up, delivered)],
        schema=DELIVERY_TRACKING_UPDATES_SCHEMA,
        orient="row",
    )
    assert inserts.is_empty() and inserts.schema == DELIVERY_TRACKING_INSERTS_SCHEMA
    assert_frame_equal(updates, expected)
    assert [change.operation for change in delivery_tracking_mutations(inserts, updates)] == [Operation.UPDATE]


def test_same_day_delivery_inserts_one_row_and_updates_it_twice():
    """Write same-day tracking milestones in chronological order."""
    arrival = datetime(2026, 1, 3, 8)
    packing = datetime(2026, 1, 3, 8, 10)
    pickup = datetime(2026, 1, 3, 8, 20)
    delivery = datetime(2026, 1, 3, 8, 40)
    orders = pl.DataFrame(
        [
            (-1, 17, arrival, packing, arrival, pickup, delivery, None),
            (-2, 23, arrival, None, arrival, None, None, None),
            (-3, None, arrival, None, None, None, None, None),
        ],
        schema=DELIVERY_TRACKING_INPUT_SCHEMA,
        orient="row",
    )

    inserts, updates = build_delivery_tracking(orders, day=DAY)
    empty_inserts, empty_updates = build_delivery_tracking(orders.clear(), day=DAY)

    assert_frame_equal(
        inserts,
        pl.DataFrame(
            [(-1, 17, "assigned", arrival, None, None), (-2, 23, "assigned", arrival, None, None)],
            schema=DELIVERY_TRACKING_INSERTS_SCHEMA,
            orient="row",
        ),
    )
    expected_updates = pl.DataFrame(
        [(-1, 17, "picked_up", arrival, pickup, None), (-1, 17, "delivered", arrival, pickup, delivery)],
        schema=DELIVERY_TRACKING_UPDATES_SCHEMA,
        orient="row",
    )
    assert_frame_equal(updates, expected_updates)
    mutations = delivery_tracking_mutations(inserts, updates)
    assert [change.operation for change in mutations] == [Operation.INSERT, Operation.UPDATE, Operation.UPDATE]
    assert_frame_equal(mutations[1].rows, expected_updates.head(1))
    assert_frame_equal(mutations[2].rows, expected_updates.tail(1))
    assert_frame_equal(empty_inserts, inserts.clear())
    assert_frame_equal(empty_updates, updates.clear())
