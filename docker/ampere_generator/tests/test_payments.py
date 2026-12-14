from datetime import date, datetime
from decimal import Decimal

import polars as pl
from polars.testing import assert_frame_equal

from ampere_generator.domain.changes import Operation
from ampere_generator.domain.schemas import (
    EXISTING_PAYMENTS_SCHEMA,
    NEW_PAYMENT_PLANS_SCHEMA,
    PAYMENT_DELIVERY_DATES_SCHEMA,
    PAYMENT_INSERTS_SCHEMA,
    PAYMENT_UPDATES_SCHEMA,
    PENDING_PAYMENTS_SCHEMA,
    PRICED_ORDERS_SCHEMA,
    ORDER_STATUS_EVENTS_SCHEMA,
    empty_order_status_events,
    empty_pending_payments,
    empty_payment_inserts,
    empty_payment_updates,
)
from ampere_generator.simulation.payments import advance_store_day_payments, build_payment_changes, payment_mutations

DAY = date(2026, 1, 4)
EARLIER = date(2026, 1, 3)
LATER = date(2026, 1, 5)
DELIVERED = 3
PACKING = 2


def _priced_orders(*orders: tuple[int, Decimal]) -> pl.DataFrame:
    arrival = datetime(2026, 1, 4, 8)
    return pl.DataFrame(
        [(ref, 101, 42, 101, DAY, arrival, 1, 2, None, total) for ref, total in orders],
        schema=PRICED_ORDERS_SCHEMA,
        orient="row",
    )


def test_due_unpaid_payment_settles_once_with_original_method_and_amount():
    """Settle the eligible unpaid row and preserve the paid row."""
    existing = pl.DataFrame(
        [
            (100, Decimal("18.3400"), "card", "unpaid", EARLIER),
            (101, Decimal("9.0000"), "cash", "unpaid", LATER),
            (102, Decimal("6.1000"), "card", "unpaid", EARLIER),
            (103, Decimal("3.5000"), "cash", "paid", EARLIER),
        ],
        schema=EXISTING_PAYMENTS_SCHEMA,
        orient="row",
    )
    deliveries = pl.DataFrame(
        [(100, DAY), (101, DAY), (102, LATER), (103, DAY)],
        schema=PAYMENT_DELIVERY_DATES_SCHEMA,
        orient="row",
    )
    plans = pl.DataFrame(schema=NEW_PAYMENT_PLANS_SCHEMA)

    inserts, updates = build_payment_changes(plans, existing, deliveries, day=DAY)

    expected = pl.DataFrame([(100, "paid", DAY)], schema=PAYMENT_UPDATES_SCHEMA, orient="row")
    assert inserts.is_empty() and inserts.schema == PAYMENT_INSERTS_SCHEMA
    assert_frame_equal(updates, expected)
    assert [change.operation for change in payment_mutations(inserts, updates)] == [Operation.UPDATE]

    updated = existing.update(updates, on="order_ref")
    assert updated.filter(pl.col("order_ref") == 100).row(0) == (100, Decimal("18.3400"), "card", "paid", DAY)
    repeated_plan = pl.DataFrame(
        [(100, Decimal("1.0000"), "cash", DAY, True)], schema=NEW_PAYMENT_PLANS_SCHEMA, orient="row"
    )
    repeated_inserts, repeated_updates = build_payment_changes(repeated_plan, updated, deliveries, day=DAY)
    assert_frame_equal(repeated_inserts, inserts)
    assert_frame_equal(repeated_updates, updates.clear())


def test_new_payments_use_prepayment_delivery_and_future_plan_dates():
    """Settle a new payment or retain its due date while unpaid."""
    plans = pl.DataFrame(
        [
            (-1, Decimal("8.5000"), "card", DAY, True),
            (-2, Decimal("12.7500"), "cash", DAY, False),
            (-3, Decimal("6.0000"), "card", LATER, False),
        ],
        schema=NEW_PAYMENT_PLANS_SCHEMA,
        orient="row",
    )
    deliveries = pl.DataFrame([(-2, DAY)], schema=PAYMENT_DELIVERY_DATES_SCHEMA, orient="row")
    existing = pl.DataFrame(schema=EXISTING_PAYMENTS_SCHEMA)

    inserts, updates = build_payment_changes(plans, existing, deliveries, day=DAY)
    empty_inserts, empty_updates = build_payment_changes(plans.clear(), existing, deliveries.clear(), day=DAY)

    expected = pl.DataFrame(
        [
            (-3, Decimal("6.0000"), "card", "unpaid", LATER),
            (-2, Decimal("12.7500"), "cash", "paid", DAY),
            (-1, Decimal("8.5000"), "card", "paid", DAY),
        ],
        schema=PAYMENT_INSERTS_SCHEMA,
        orient="row",
    )
    assert_frame_equal(inserts, expected)
    assert updates.is_empty() and updates.schema == PAYMENT_UPDATES_SCHEMA
    assert_frame_equal(empty_inserts, expected.clear())
    assert_frame_equal(empty_updates, updates)


def test_store_day_payments_carry_delivery_until_the_plan_is_due():
    """Yesterday's delivery settles today through a payment update."""
    amount = Decimal("14.5000")
    orders = _priced_orders((-1, amount))
    events = pl.DataFrame(
        [(-1, DELIVERED, datetime(2026, 1, 4, 9))],
        schema=ORDER_STATUS_EVENTS_SCHEMA,
        orient="row",
    )

    first = advance_store_day_payments(
        orders,
        empty_pending_payments(),
        events,
        DAY,
        delivered_status_id=DELIVERED,
        method="card",
        settlement_delay_days=1,
    )
    assert_frame_equal(
        first.payment_inserts,
        pl.DataFrame([(-1, amount, "card", "unpaid", LATER)], schema=PAYMENT_INSERTS_SCHEMA, orient="row"),
    )
    assert_frame_equal(first.payment_updates, empty_payment_updates())
    assert_frame_equal(
        first.pending_payments,
        pl.DataFrame([(-1, "card", amount, "unpaid", LATER, DAY)], schema=PENDING_PAYMENTS_SCHEMA, orient="row"),
    )

    second = advance_store_day_payments(
        orders.clear(),
        first.pending_payments,
        empty_order_status_events(),
        LATER,
        delivered_status_id=DELIVERED,
        method="card",
        settlement_delay_days=1,
    )
    assert_frame_equal(second.payment_inserts, empty_payment_inserts())
    assert_frame_equal(
        second.payment_updates,
        pl.DataFrame([(-1, "paid", LATER)], schema=PAYMENT_UPDATES_SCHEMA, orient="row"),
    )
    assert_frame_equal(second.pending_payments, empty_pending_payments())


def test_store_day_payments_settle_only_delivered_new_orders():
    """Keep a due payment unpaid for an order that has only reached packing."""
    delivered_amount = Decimal("14.5000")
    packed_amount = Decimal("8.2500")
    orders = _priced_orders((-1, delivered_amount), (-2, packed_amount))
    events = pl.DataFrame(
        [(-1, DELIVERED, datetime(2026, 1, 4, 9)), (-2, PACKING, datetime(2026, 1, 4, 8, 10))],
        schema=ORDER_STATUS_EVENTS_SCHEMA,
        orient="row",
    )

    result = advance_store_day_payments(
        orders,
        empty_pending_payments(),
        events,
        DAY,
        delivered_status_id=DELIVERED,
        method="card",
        settlement_delay_days=0,
    )
    assert_frame_equal(
        result.payment_inserts,
        pl.DataFrame(
            [(-2, packed_amount, "card", "unpaid", DAY), (-1, delivered_amount, "card", "paid", DAY)],
            schema=PAYMENT_INSERTS_SCHEMA,
            orient="row",
        ),
    )
    assert_frame_equal(result.payment_updates, empty_payment_updates())
    assert_frame_equal(
        result.pending_payments,
        pl.DataFrame([(-2, "card", packed_amount, "unpaid", DAY, None)], schema=PENDING_PAYMENTS_SCHEMA, orient="row"),
    )
