"""Define Polars frame schemas used by the v2 generator.

Empty-frame helpers preserve the expected columns and types when a simulation
phase produces no rows.
"""

import polars as pl

ACTIVE_CLIENTS_SCHEMA = pl.Schema(
    {
        "client_ref": pl.Int64,
        "preferred_store_id": pl.Int64,
        "registration_date": pl.Date,
    }
)

ASSORTMENT_SCHEMA = pl.Schema(
    {
        "store_id": pl.Int64,
        "product_id": pl.Int64,
        "unit_type": pl.String,
        "price": pl.Decimal(precision=10, scale=2),
        "selection_weight": pl.Float64,
        "valid_from": pl.Date,
        "valid_to": pl.Date,
    }
)

COURIERS_SCHEMA = pl.Schema(
    {
        "courier_id": pl.Int64,
        "store_id": pl.Int64,
        "delivery_type_id": pl.Int16,
        "active_flag": pl.Boolean,
    }
)

COURIER_CALENDAR_SCHEMA = pl.Schema(
    {
        "courier_id": pl.Int64,
        "next_available_at": pl.Datetime("us"),
        "shift_starts_at": pl.Datetime("us"),
        "shift_ends_at": pl.Datetime("us"),
    }
)

COURIER_SERVICE_REQUESTS_SCHEMA = pl.Schema(
    {
        "order_ref": pl.Int64,
        "requested_at": pl.Datetime("us"),
        "service_seconds": pl.Int64,
    }
)

ASSIGNED_COURIER_REQUESTS_SCHEMA = pl.Schema({**COURIER_SERVICE_REQUESTS_SCHEMA, "courier_id": pl.Int64})

NEW_COURIER_REQUESTS_SCHEMA = pl.Schema({**COURIER_SERVICE_REQUESTS_SCHEMA, "delivery_type_id": pl.Int16})

COURIER_SCHEDULE_SCHEMA = pl.Schema(
    {
        "order_ref": pl.Int64,
        "courier_id": pl.Int64,
        "service_started_at": pl.Datetime("us"),
        "service_finished_at": pl.Datetime("us"),
    }
)

OPEN_ORDERS_SCHEMA = pl.Schema(
    {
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
)

OPEN_ORDERS_SNAPSHOT_SCHEMA = pl.Schema({"store_id": pl.Int64, **OPEN_ORDERS_SCHEMA})

ORDER_LIFECYCLE_SCHEMA = pl.Schema(
    {
        "order_ref": pl.Int64,
        "arrival_at": pl.Datetime("us"),
        "packing_at": pl.Datetime("us"),
        "picked_up_at": pl.Datetime("us"),
        "delivered_at": pl.Datetime("us"),
        "last_status_id": pl.Int16,
        "last_status_at": pl.Datetime("us"),
    }
)

ORDER_STATUS_EVENTS_SCHEMA = pl.Schema(
    {
        "order_ref": pl.Int64,
        "order_status_id": pl.Int16,
        "status_datetime": pl.Datetime("us"),
    }
)

DELIVERY_TRACKING_INPUT_SCHEMA = pl.Schema(
    {
        "order_ref": pl.Int64,
        "courier_id": pl.Int64,
        "arrival_at": pl.Datetime("us"),
        "packing_at": pl.Datetime("us"),
        "assigned_at": pl.Datetime("us"),
        "picked_up_at": pl.Datetime("us"),
        "delivered_at": pl.Datetime("us"),
        "published_status": pl.String,
    }
)

DELIVERY_TRACKING_INSERTS_SCHEMA = pl.Schema(
    {
        "order_ref": pl.Int64,
        "courier_id": pl.Int64,
        "status": pl.String,
        "assigned_at": pl.Datetime("us"),
        "picked_up_at": pl.Datetime("us"),
        "delivered_at": pl.Datetime("us"),
    }
)

DELIVERY_TRACKING_UPDATES_SCHEMA = DELIVERY_TRACKING_INSERTS_SCHEMA

NEW_PAYMENT_PLANS_SCHEMA = pl.Schema(
    {
        "order_ref": pl.Int64,
        "amount": pl.Decimal(precision=12, scale=4),
        "method": pl.String,
        "planned_date": pl.Date,
        "prepay_today": pl.Boolean,
    }
)

PAYMENT_INSERTS_SCHEMA = pl.Schema(
    {
        "order_ref": pl.Int64,
        "amount": pl.Decimal(precision=12, scale=4),
        "method": pl.String,
        "payment_status": pl.String,
        "payment_date": pl.Date,
    }
)

EXISTING_PAYMENTS_SCHEMA = PAYMENT_INSERTS_SCHEMA
PAYMENT_DELIVERY_DATES_SCHEMA = pl.Schema({"order_ref": pl.Int64, "delivered_on": pl.Date})
PAYMENT_UPDATES_SCHEMA = pl.Schema({"order_ref": pl.Int64, "payment_status": pl.String, "payment_date": pl.Date})

PENDING_PAYMENTS_SCHEMA = pl.Schema(
    {
        "order_ref": pl.Int64,
        "method": pl.String,
        "amount": pl.Decimal(precision=12, scale=4),
        "payment_status": pl.String,
        "scheduled_date": pl.Date,
        "delivered_on": pl.Date,
    }
)

PENDING_PAYMENTS_SNAPSHOT_SCHEMA = pl.Schema({"store_id": pl.Int64, **PENDING_PAYMENTS_SCHEMA})

NEW_CLIENTS_SCHEMA = pl.Schema(
    {
        "client_ref": pl.Int64,
        "fullname": pl.String,
        "preferred_store_id": pl.Int64,
        "registration_date": pl.Date,
    }
)

DEMAND_SCHEMA = pl.Schema(
    {
        "client_ref": pl.Int64,
        "store_id": pl.Int64,
        "order_date": pl.Date,
        "arrival_at": pl.Datetime("us"),
    }
)

ORDER_HEADERS_SCHEMA = pl.Schema(
    {
        "order_ref": pl.Int64,
        "client_ref": pl.Int64,
        "store_id": pl.Int64,
        "order_zone_id": pl.Int64,
        "order_date": pl.Date,
        "arrival_at": pl.Datetime("us"),
        "order_source_id": pl.Int16,
        "delivery_type_id": pl.Int16,
        "courier_id": pl.Int64,
    }
)

ORDER_TOTALS_SCHEMA = pl.Schema(
    {
        "order_ref": pl.Int64,
        "total_amount": pl.Decimal(precision=12, scale=4),
    }
)

PRICED_ORDERS_SCHEMA = pl.Schema({**ORDER_HEADERS_SCHEMA, "total_amount": ORDER_TOTALS_SCHEMA["total_amount"]})

BASKET_SELECTION_SCHEMA = pl.Schema(
    {
        "order_ref": pl.Int64,
        "product_id": pl.Int64,
        "unit_type": pl.String,
        "sales_price": pl.Decimal(precision=10, scale=2),
    }
)

ORDER_LINES_SCHEMA = pl.Schema(
    {
        "order_ref": pl.Int64,
        "product_id": pl.Int64,
        "quantity": pl.Decimal(precision=6, scale=2),
        "sales_price": pl.Decimal(precision=10, scale=2),
        "line_amount": pl.Decimal(precision=16, scale=2),
    }
)


def empty_active_clients() -> pl.DataFrame:
    """Return an empty DataFrame with the schema for active clients."""
    return pl.DataFrame(schema=ACTIVE_CLIENTS_SCHEMA)


def empty_new_clients() -> pl.DataFrame:
    """Return an empty DataFrame with the schema for new clients."""
    return pl.DataFrame(schema=NEW_CLIENTS_SCHEMA)


def empty_demand() -> pl.DataFrame:
    """Return an empty DataFrame with the schema for order demand."""
    return pl.DataFrame(schema=DEMAND_SCHEMA)


def empty_order_headers() -> pl.DataFrame:
    """Return an empty DataFrame with the schema for order headers."""
    return pl.DataFrame(schema=ORDER_HEADERS_SCHEMA)


def empty_basket_selections() -> pl.DataFrame:
    """Return an empty DataFrame with the schema for basket selections."""
    return pl.DataFrame(schema=BASKET_SELECTION_SCHEMA)


def empty_assortment() -> pl.DataFrame:
    """Return an empty DataFrame with the schema for assortment."""
    return pl.DataFrame(schema=ASSORTMENT_SCHEMA)


def empty_couriers() -> pl.DataFrame:
    """Return an empty DataFrame with the schema for couriers."""
    return pl.DataFrame(schema=COURIERS_SCHEMA)


def empty_courier_calendar() -> pl.DataFrame:
    """Return an empty DataFrame with the schema for courier calendar."""
    return pl.DataFrame(schema=COURIER_CALENDAR_SCHEMA)


def empty_courier_schedule() -> pl.DataFrame:
    """Return an empty DataFrame with the schema for courier schedules."""
    return pl.DataFrame(schema=COURIER_SCHEDULE_SCHEMA)


def empty_open_orders() -> pl.DataFrame:
    """Return an empty DataFrame with the schema for open orders."""
    return pl.DataFrame(schema=OPEN_ORDERS_SCHEMA)


def empty_order_status_events() -> pl.DataFrame:
    """Return an empty DataFrame with the schema for order status events."""
    return pl.DataFrame(schema=ORDER_STATUS_EVENTS_SCHEMA)


def empty_delivery_tracking_inserts() -> pl.DataFrame:
    """Return a typed empty frame for tracking inserts."""
    return pl.DataFrame(schema=DELIVERY_TRACKING_INSERTS_SCHEMA)


def empty_delivery_tracking_updates() -> pl.DataFrame:
    """Return a typed empty frame for assignments progressing to pickup."""
    return pl.DataFrame(schema=DELIVERY_TRACKING_UPDATES_SCHEMA)


def empty_pending_payments() -> pl.DataFrame:
    """Return an empty DataFrame with the schema for pending payments."""
    return pl.DataFrame(schema=PENDING_PAYMENTS_SCHEMA)


def empty_payment_inserts() -> pl.DataFrame:
    """Return a typed empty frame for payment inserts."""
    return pl.DataFrame(schema=PAYMENT_INSERTS_SCHEMA)


def empty_payment_updates() -> pl.DataFrame:
    """Return a typed empty frame for payment settlement updates."""
    return pl.DataFrame(schema=PAYMENT_UPDATES_SCHEMA)


def empty_order_lines() -> pl.DataFrame:
    """Return an empty DataFrame with the schema for order lines."""
    return pl.DataFrame(schema=ORDER_LINES_SCHEMA)


def empty_order_totals() -> pl.DataFrame:
    """Return an empty DataFrame with the schema for order totals."""
    return pl.DataFrame(schema=ORDER_TOTALS_SCHEMA)
