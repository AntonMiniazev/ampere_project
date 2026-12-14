import polars as pl
from ampere_generator.domain.schemas import (
    empty_active_clients,
    empty_assortment,
    empty_couriers,
    empty_courier_calendar,
    empty_open_orders,
    empty_pending_payments,
)


def test_empty_active_clients_has_expected_schema():
    """The empty active clients frame has the correct schema."""
    frame = empty_active_clients()
    assert frame.is_empty()
    assert frame.schema == {
        "client_ref": pl.Int64,
        "preferred_store_id": pl.Int64,
        "registration_date": pl.Date,
    }


def test_empty_assortment_has_expected_schema():
    """The empty assortment frame has the correct schema."""
    frame = empty_assortment()
    assert frame.is_empty()
    assert frame.schema == {
        "store_id": pl.Int64,
        "product_id": pl.Int64,
        "unit_type": pl.String,
        "price": pl.Decimal(precision=10, scale=2),
        "selection_weight": pl.Float64,
        "valid_from": pl.Date,
        "valid_to": pl.Date,
    }


def test_empty_couriers_has_expected_schema():
    """The empty couriers frame has the correct schema."""
    frame = empty_couriers()
    assert frame.is_empty()
    assert frame.schema == {
        "courier_id": pl.Int64,
        "store_id": pl.Int64,
        "delivery_type_id": pl.Int16,
        "active_flag": pl.Boolean,
    }


def test_empty_courier_calendar_has_expected_schema():
    """The empty courier calendar frame has the correct schema."""
    frame = empty_courier_calendar()
    assert frame.is_empty()
    assert frame.schema == {
        "courier_id": pl.Int64,
        "next_available_at": pl.Datetime("us"),
        "shift_starts_at": pl.Datetime("us"),
        "shift_ends_at": pl.Datetime("us"),
    }


def test_empty_open_orders_has_expected_schema():
    """The empty open orders frame has the correct schema."""
    frame = empty_open_orders()
    assert frame.is_empty()
    assert frame.schema == {
        "order_ref": pl.Int64,
        "order_date": pl.Date,
        "arrival_at": pl.Datetime("us"),
        "delivery_type_id": pl.Int16,
        "total_amount": pl.Decimal(precision=12, scale=4),
        "courier_id": pl.Int64,
        "last_status_code": pl.Int16,
        "last_status_at": pl.Datetime("us"),
        "packed_at": pl.Datetime("us"),
        "assigned_at": pl.Datetime("us"),
        "picked_up_at": pl.Datetime("us"),
    }


def test_empty_pending_payments_has_expected_schema():
    """The empty pending payments frame has the correct schema."""
    frame = empty_pending_payments()
    assert frame.is_empty()
    assert frame.schema == {
        "order_ref": pl.Int64,
        "method": pl.String,
        "amount": pl.Decimal(precision=12, scale=4),
        "payment_status": pl.String,
        "scheduled_date": pl.Date,
        "delivered_on": pl.Date,
    }
