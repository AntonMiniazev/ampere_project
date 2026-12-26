from dataclasses import replace
from datetime import date, datetime
from decimal import Decimal

import polars as pl
import pytest
from sqlalchemy import create_engine

from ampere_generator.domain.changes import Mutation, Operation, StoreDayResult
from ampere_generator.domain.models import Store, StoreState
from ampere_generator.domain.schemas import (
    DELIVERY_TRACKING_INPUT_SCHEMA,
    NEW_CLIENTS_SCHEMA,
    ORDER_LINES_SCHEMA,
    ORDER_STATUS_EVENTS_SCHEMA,
    PAYMENT_INSERTS_SCHEMA,
    PAYMENT_UPDATES_SCHEMA,
    PRICED_ORDERS_SCHEMA,
    empty_active_clients,
    empty_assortment,
    empty_courier_calendar,
    empty_couriers,
    empty_open_orders,
    empty_pending_payments,
)
from ampere_generator.persistence.writers import WriteReferences, apply_store_day, consolidate_day
from ampere_generator.simulation.tracking import build_delivery_tracking, delivery_tracking_mutations

DAY = date(2026, 1, 4)
NEXT_DAY = date(2026, 1, 5)


@pytest.fixture
def connection():
    """Create isolated tables with generated IDs and foreign keys."""
    engine = create_engine("sqlite+pysqlite:///:memory:")
    try:
        with engine.connect() as conn:
            conn.exec_driver_sql("PRAGMA foreign_keys = ON")
            conn.commit()
            with conn.begin():
                for ddl in (
                    "CREATE TABLE clients (id INTEGER PRIMARY KEY, fullname TEXT NOT NULL, "
                    "preferred_store_id INTEGER NOT NULL, registration_date DATE NOT NULL, "
                    "updated_at DATE, churned BOOLEAN NOT NULL)",
                    "CREATE TABLE orders (id INTEGER PRIMARY KEY, client_id INTEGER NOT NULL REFERENCES clients(id), "
                    "order_date DATE NOT NULL, order_source_id INTEGER NOT NULL, store_id INTEGER NOT NULL, "
                    "order_zone_id INTEGER, preferred_zone_id_at_order INTEGER, delivery_type_id INTEGER NOT NULL, "
                    "total_amount NUMERIC(12, 4) NOT NULL)",
                    "CREATE TABLE order_product (order_id INTEGER NOT NULL REFERENCES orders(id), "
                    "product_id INTEGER NOT NULL, order_date DATE NOT NULL, quantity NUMERIC(6, 2) NOT NULL, "
                    "sales_price NUMERIC(10, 2) NOT NULL, PRIMARY KEY (order_id, product_id))",
                    "CREATE TABLE order_status_history (order_id INTEGER NOT NULL REFERENCES orders(id), "
                    "order_status_id INTEGER NOT NULL, status_datetime DATETIME NOT NULL, "
                    "PRIMARY KEY (order_id, order_status_id))",
                    "CREATE TABLE delivery_tracking (order_id INTEGER PRIMARY KEY REFERENCES orders(id), "
                    "courier_id INTEGER NOT NULL, status TEXT NOT NULL, assigned_at DATETIME NOT NULL, "
                    "picked_up_at DATETIME, delivered_at DATETIME)",
                    "CREATE TABLE payments (order_id INTEGER PRIMARY KEY REFERENCES orders(id), "
                    "amount NUMERIC(12, 4) NOT NULL, method TEXT NOT NULL, payment_status TEXT NOT NULL, payment_date DATE)",
                ):
                    conn.exec_driver_sql(ddl)
            with conn.begin():
                conn.exec_driver_sql("BEGIN")
                yield conn
    finally:
        engine.dispose()


@pytest.fixture
def store_day():
    """Reuse temporary references across dependent store-day mutations."""
    arrival, packed, assigned, picked_up, delivered = (datetime(2026, 1, 4, 8, minute) for minute in (0, 5, 10, 15, 35))
    clients = pl.DataFrame(
        [(-1, "Ada", 42, DAY), (-2, "Grace", 42, DAY), (-3, "Lin", 42, DAY)],
        schema=NEW_CLIENTS_SCHEMA,
        orient="row",
    ).with_columns(churned=pl.lit(False))
    orders = pl.DataFrame(
        [
            (-1, -2, 42, 101, DAY, arrival, 1, 2, None, Decimal("14.5000")),
            (-2, -3, 42, 101, DAY, arrival, 1, 2, None, Decimal("9.2500")),
        ],
        schema=PRICED_ORDERS_SCHEMA,
        orient="row",
    )
    products = pl.DataFrame(
        [(-1, 10, Decimal("2"), Decimal("7.25"), Decimal("14.50"))],
        schema=ORDER_LINES_SCHEMA,
        orient="row",
    )
    tracking = pl.DataFrame(
        [(-1, 7, arrival, packed, assigned, picked_up, delivered, None)],
        schema=DELIVERY_TRACKING_INPUT_SCHEMA,
        orient="row",
    )
    assignment, pickup, delivery = delivery_tracking_mutations(*build_delivery_tracking(tracking, day=DAY))
    statuses = pl.DataFrame(
        [(-1, 1, arrival), (-1, 2, packed), (-1, 3, delivered)],
        schema=ORDER_STATUS_EVENTS_SCHEMA,
        orient="row",
    )
    payments = pl.DataFrame(
        [(-1, Decimal("14.5000"), "card", "unpaid", NEXT_DAY)],
        schema=PAYMENT_INSERTS_SCHEMA,
        orient="row",
    )
    state = StoreState(
        store=Store(id=42, name="Test Store", city="Test City", zone_ids=(101,)),
        active_clients=empty_active_clients(),
        assortment=empty_assortment(),
        couriers=empty_couriers(),
        open_orders=empty_open_orders(),
        pending_payments=empty_pending_payments(),
        courier_calendar=empty_courier_calendar(),
    )
    return StoreDayResult(
        business_date=DAY,
        mutations=(
            Mutation("clients", Operation.INSERT, clients),
            Mutation("orders", Operation.INSERT, orders),
            Mutation("order_product", Operation.INSERT, products),
            assignment,
            Mutation("order_status_history", Operation.INSERT, statuses),
            pickup,
            delivery,
            Mutation("payments", Operation.INSERT, payments),
        ),
        next_state=state,
    )


def test_store_day_writer_resolves_ids_and_settles_payment_on_next_day(connection, store_day):
    """Persist linked rows and reuse their ID maps on another date."""
    initial = WriteReferences()
    written = apply_store_day(connection, "main", store_day, initial, batch_size=2)
    order_id = written.order_ids[-1]
    assert connection.exec_driver_sql("SELECT id, fullname FROM clients ORDER BY id").all() == [
        (written.client_ids[-1], "Ada"),
        (written.client_ids[-2], "Grace"),
        (written.client_ids[-3], "Lin"),
    ]
    assert connection.exec_driver_sql("SELECT id, client_id FROM orders ORDER BY id").all() == [
        (order_id, written.client_ids[-2]),
        (written.order_ids[-2], written.client_ids[-3]),
    ]
    assert connection.exec_driver_sql("SELECT order_id, order_date FROM order_product").one() == (
        order_id,
        DAY.isoformat(),
    )
    assert connection.exec_driver_sql(
        "SELECT order_id, order_status_id FROM order_status_history ORDER BY order_status_id"
    ).all() == [(order_id, status) for status in (1, 2, 3)]
    assert connection.exec_driver_sql("SELECT order_id, status FROM delivery_tracking").one() == (order_id, "delivered")
    assert connection.exec_driver_sql("SELECT order_id, payment_status FROM payments").one() == (order_id, "unpaid")

    churn = pl.DataFrame({"client_ref": [-3], "churned": [True], "updated_at": [NEXT_DAY]})
    settlement = pl.DataFrame([(-1, "paid", NEXT_DAY)], schema=PAYMENT_UPDATES_SCHEMA, orient="row")
    second_day = replace(
        store_day,
        business_date=NEXT_DAY,
        mutations=(Mutation("clients", Operation.UPDATE, churn), Mutation("payments", Operation.UPDATE, settlement)),
    )
    assert apply_store_day(connection, "main", second_day, written, batch_size=2) == written
    assert connection.exec_driver_sql(
        "SELECT order_id, amount, method, payment_status, payment_date FROM payments"
    ).one() == (order_id, 14.5, "card", "paid", NEXT_DAY.isoformat())
    assert connection.exec_driver_sql("SELECT id, updated_at FROM clients WHERE churned").one() == (
        written.client_ids[-3],
        NEXT_DAY.isoformat(),
    )
    assert initial == WriteReferences()


def test_store_day_writer_rolls_back_inserts_when_order_reference_is_unresolved(connection, store_day):
    """Keep the database and ID maps intact when a reference fails."""
    client_insert, order_insert, line_insert = store_day.mutations[:3]
    invalid_line = replace(line_insert, rows=line_insert.rows.with_columns(order_ref=pl.lit(-99, dtype=pl.Int64)))
    failed = replace(store_day, mutations=(client_insert, order_insert, invalid_line))
    initial = WriteReferences()
    provisional = []

    with pytest.raises(ValueError, match="unresolved order_ref: -99"):
        try:
            apply_store_day(connection, "main", failed, initial, batch_size=2, capture=provisional.append)
        except ValueError:
            assert [chunk.table for chunk in provisional] == ["clients", "clients", "orders"]
            provisional.clear()
            raise

    assert connection.exec_driver_sql("SELECT count(*) FROM clients").scalar_one() == 0
    assert connection.exec_driver_sql("SELECT count(*) FROM orders").scalar_one() == 0
    assert initial == WriteReferences()
    assert provisional == []


def test_consolidation_keeps_sparse_store_milestones_in_order():
    """A store without a pickup can still contribute a delivery to the last phase."""
    def change(ref, status, phase):
        rows = pl.DataFrame({"order_ref": [ref], "status": [status]})
        return Mutation("delivery_tracking", Operation.UPDATE, rows, phase=phase)

    changes = consolidate_day([
        (change(1, "delivered", 8),),
        (change(2, "picked_up", 6), change(2, "delivered", 8)),
    ])
    assert [m.rows.rows() for m in changes] == [[(2, "picked_up")], [(1, "delivered"), (2, "delivered")]]
    with pytest.raises(ValueError, match="Incompatible"):
        consolidate_day([(changes[0],), (replace(changes[0], table="payments"),)])
