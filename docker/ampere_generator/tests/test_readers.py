from datetime import date, datetime
from decimal import Decimal
from unittest.mock import MagicMock

import polars as pl
import pytest
from polars.testing import assert_frame_equal
from sqlalchemy import create_engine

from ampere_generator.domain.models import Store
from ampere_generator.domain.schemas import (
    ACTIVE_CLIENTS_SCHEMA,
    ASSORTMENT_SCHEMA,
    COURIERS_SCHEMA,
    COURIER_CALENDAR_SCHEMA,
    OPEN_ORDERS_SCHEMA,
    OPEN_ORDERS_SNAPSHOT_SCHEMA,
    PENDING_PAYMENTS_SCHEMA,
    PENDING_PAYMENTS_SNAPSHOT_SCHEMA,
    empty_active_clients,
    empty_assortment,
    empty_couriers,
)
from ampere_generator.persistence import readers
from ampere_generator.persistence.readers import (
    ReferenceSnapshot,
    build_initial_store_states,
    load_active_clients,
    load_assortment,
    load_couriers,
    load_open_orders,
    load_order_status_ids,
    load_pending_payments,
    load_reference_snapshot,
    load_store_day_snapshot,
    load_stores,
    read_reference_snapshot,
    read_stores,
)
from ampere_generator.settings import DatabaseSettings


def test_load_store_day_snapshot_routes_pending_work_at_midnight(monkeypatch):
    """Attach open orders and pending payments to their respective stores."""
    connection = object()
    day = date(2026, 1, 5)
    before = datetime(2026, 1, 5)
    arrival = datetime(2026, 1, 4, 8)
    status_ids = {"created": 1, "packing": 2, "on delivery": 5, "delivered": 3}
    reference = ReferenceSnapshot(
        stores=[Store(7, "Seven", "City", (10,)), Store(42, "Forty-two", "City", (11,))],
        active_clients=empty_active_clients(),
        assortment=empty_assortment(),
        couriers=empty_couriers(),
    )
    open_orders = pl.DataFrame(
        [(42, 101, arrival.date(), arrival, 2, Decimal("14.5000"), None, 1, arrival, None, None, None)],
        schema=OPEN_ORDERS_SNAPSHOT_SCHEMA,
        orient="row",
    )
    pending = pl.DataFrame(
        [(7, 102, "card", Decimal("18.3400"), "unpaid", day, arrival.date())],
        schema=PENDING_PAYMENTS_SNAPSHOT_SCHEMA,
        orient="row",
    )
    read_reference = MagicMock(return_value=reference)
    read_statuses = MagicMock(return_value=status_ids)
    read_open = MagicMock(return_value=open_orders)
    read_pending = MagicMock(return_value=pending)
    monkeypatch.setattr(readers, "load_reference_snapshot", read_reference)
    monkeypatch.setattr(readers, "load_order_status_ids", read_statuses)
    monkeypatch.setattr(readers, "load_open_orders", read_open)
    monkeypatch.setattr(readers, "load_pending_payments", read_pending)

    snapshot = load_store_day_snapshot(connection, "ampere_test", day)

    read_reference.assert_called_once_with(connection, "ampere_test")
    read_statuses.assert_called_once_with(connection, "ampere_test")
    read_open.assert_called_once_with(connection, "ampere_test", before=before, status_ids=status_ids)
    read_pending.assert_called_once_with(connection, "ampere_test", before=before, delivered_status_id=3)
    assert snapshot.status_ids == status_ids
    assert_frame_equal(snapshot.states[42].open_orders, open_orders.drop("store_id"))
    assert_frame_equal(snapshot.states[7].pending_payments, pending.drop("store_id"))
    assert_frame_equal(snapshot.states[7].open_orders, pl.DataFrame(schema=OPEN_ORDERS_SCHEMA))
    assert_frame_equal(snapshot.states[42].pending_payments, pl.DataFrame(schema=PENDING_PAYMENTS_SCHEMA))


def test_load_order_status_ids_normalizes_names_and_rejects_duplicates(store_connection):
    """Resolve normalized lifecycle names and reject ambiguous IDs."""
    connection = store_connection
    connection.exec_driver_sql("CREATE TABLE order_statuses (id INTEGER, order_status TEXT NOT NULL)")
    connection.exec_driver_sql(
        "INSERT INTO order_statuses VALUES "
        "(7, ' Created '), (2, 'PACKING'), (9, 'delivered'), (5, ' On delivery '), (10, 'other')"
    )

    assert load_order_status_ids(connection, "main") == {"created": 7, "packing": 2, "on delivery": 5, "delivered": 9}

    connection.exec_driver_sql("INSERT INTO order_statuses VALUES (11, ' packing ')")
    with pytest.raises(ValueError, match="Duplicate order status name 'packing'"):
        load_order_status_ids(connection, "main")


def test_load_pending_payments_recovers_delivery_evidence_before_the_boundary(store_connection):
    """Keep unpaid rows and include only deliveries before the cutoff."""
    connection = store_connection
    connection.exec_driver_sql("CREATE TABLE orders (id INTEGER, store_id INTEGER)")
    connection.exec_driver_sql(
        "CREATE TABLE payments (order_id INTEGER, amount NUMERIC(12,4), method TEXT, "
        "payment_status TEXT, payment_date DATE)"
    )
    connection.exec_driver_sql(
        "CREATE TABLE order_status_history (order_id INTEGER, order_status_id INTEGER, status_datetime DATETIME)"
    )
    connection.exec_driver_sql("INSERT INTO orders VALUES (100, 42), (101, 7), (102, 42)")
    connection.exec_driver_sql(
        "INSERT INTO payments VALUES (100, 18.34, 'card', 'unpaid', '2026-01-05'), "
        "(101, 9.50, 'cash', 'unpaid', '2026-01-05'), (102, 5.00, 'cash', 'paid', '2026-01-04')"
    )
    connection.exec_driver_sql(
        "INSERT INTO order_status_history VALUES "
        "(100, 9, '2026-01-03 15:00:00.000000'), (100, 9, '2026-01-04 08:30:00.000000'), "
        "(101, 2, '2026-01-04 21:00:00.000000'), (101, 9, '2026-01-05 00:00:00.000000'), "
        "(102, 9, '2026-01-04 09:00:00.000000')"
    )
    cutoff = datetime(2026, 1, 5)

    actual = load_pending_payments(connection, "main", before=cutoff, delivered_status_id=9)

    expected = pl.DataFrame(
        [
            (7, 101, "cash", Decimal("9.5000"), "unpaid", date(2026, 1, 5), None),
            (42, 100, "card", Decimal("18.3400"), "unpaid", date(2026, 1, 5), date(2026, 1, 4)),
        ],
        schema=PENDING_PAYMENTS_SNAPSHOT_SCHEMA,
        orient="row",
    )
    assert_frame_equal(actual, expected)
    store_42 = actual.partition_by("store_id", as_dict=True)[(42,)].drop("store_id")
    assert store_42.schema == PENDING_PAYMENTS_SCHEMA

    connection.exec_driver_sql("UPDATE payments SET payment_status = 'paid'")
    empty = load_pending_payments(connection, "main", before=cutoff, delivered_status_id=9)
    assert_frame_equal(empty, expected.clear())


@pytest.fixture
def open_order_connection(store_connection):
    """Add the source tables needed to reconstruct open orders."""
    connection = store_connection
    connection.exec_driver_sql(
        "CREATE TABLE orders (id INTEGER, store_id INTEGER, order_date DATE, "
        "total_amount NUMERIC(12,4), delivery_type_id INTEGER NOT NULL)"
    )
    connection.exec_driver_sql(
        "CREATE TABLE order_status_history (order_id INTEGER, order_status_id INTEGER, status_datetime DATETIME)"
    )
    connection.exec_driver_sql(
        "CREATE TABLE delivery_tracking (order_id INTEGER, courier_id INTEGER, status TEXT, "
        "assigned_at DATETIME, picked_up_at DATETIME, delivered_at DATETIME)"
    )
    connection.exec_driver_sql(
        "CREATE TABLE delivery_resource (id INTEGER, store_id INTEGER, delivery_type_id INTEGER, active_flag BOOLEAN)"
    )
    return connection


def test_load_open_orders_uses_lifecycle_rank_and_cutoff(open_order_connection):
    """Recover pickup and courier evidence at an open-order cutoff."""
    connection = open_order_connection
    connection.exec_driver_sql(
        "INSERT INTO orders VALUES (100,42,'2026-01-04',18.34,1), "
        "(101,42,'2026-01-04',9.50,2), (102,7,'2026-01-05',5.00,3)"
    )
    connection.exec_driver_sql(
        "INSERT INTO order_status_history VALUES "
        "(100,2,'2026-01-04 20:00:00.000000'), (100,7,'2026-01-04 20:00:00.000000'), "
        "(100,5,'2026-01-04 20:10:00.000000'), "
        "(100,9,'2026-01-05 00:00:00.000000'), (101,7,'2026-01-04 20:00:00.000000'), "
        "(101,9,'2026-01-04 21:00:00.000000'), (102,7,'2026-01-05 00:00:00.000000')"
    )
    connection.exec_driver_sql(
        "INSERT INTO delivery_tracking VALUES "
        "(100,17,'picked_up','2026-01-04 20:05:00.000000','2026-01-04 20:10:00.000000',NULL)"
    )
    connection.exec_driver_sql("INSERT INTO delivery_resource VALUES (17,42,1,FALSE)")

    actual = load_open_orders(
        connection,
        "main",
        before=datetime(2026, 1, 5),
        status_ids={"created": 7, "packing": 2, "on delivery": 5, "delivered": 9},
    )

    arrival = datetime(2026, 1, 4, 20)
    expected = pl.DataFrame(
        [
            (
                42,
                100,
                date(2026, 1, 4),
                arrival,
                1,
                Decimal("18.3400"),
                17,
                5,
                datetime(2026, 1, 4, 20, 10),
                arrival,
                datetime(2026, 1, 4, 20, 5),
                datetime(2026, 1, 4, 20, 10),
            )
        ],
        schema=OPEN_ORDERS_SNAPSHOT_SCHEMA,
        orient="row",
    )
    assert_frame_equal(actual, expected)
    assert actual.drop("store_id").schema == OPEN_ORDERS_SCHEMA


def test_load_open_orders_retains_unassigned_orders_and_rejects_duplicate_tracking(open_order_connection):
    """Recover tracking as of the cutoff and reject duplicate rows."""
    connection = open_order_connection
    cutoff = datetime(2026, 1, 5)
    ids = {"created": 7, "packing": 2, "on delivery": 5, "delivered": 9}
    empty = load_open_orders(connection, "main", before=cutoff, status_ids=ids)
    assert empty.is_empty() and empty.schema == OPEN_ORDERS_SNAPSHOT_SCHEMA
    connection.exec_driver_sql("INSERT INTO orders VALUES (100,42,'2026-01-04',18.34,1)")
    connection.exec_driver_sql("INSERT INTO order_status_history VALUES (100,7,'2026-01-04 20:00:00.000000')")

    actual = load_open_orders(connection, "main", before=cutoff, status_ids=ids)
    assert actual.select("order_ref", "courier_id", "delivery_type_id", "assigned_at", "picked_up_at").rows() == [
        (100, None, 1, None, None)
    ]
    connection.exec_driver_sql("INSERT INTO delivery_resource VALUES (17,42,1,TRUE),(18,42,1,TRUE)")
    connection.exec_driver_sql(
        "INSERT INTO delivery_tracking VALUES "
        "(100,17,'picked_up','2026-01-04 21:00:00.000000','2026-01-05 00:00:00.000000',NULL)"
    )
    assigned = load_open_orders(connection, "main", before=cutoff, status_ids=ids)
    assert assigned.select("courier_id", "delivery_type_id", "assigned_at", "picked_up_at").rows() == [
        (17, 1, datetime(2026, 1, 4, 21), None)
    ]
    connection.exec_driver_sql(
        "INSERT INTO delivery_tracking VALUES (100,18,'assigned','2026-01-04 21:00:00.000000',NULL,NULL)"
    )
    with pytest.raises(ValueError, match="one open-order snapshot row"):
        load_open_orders(connection, "main", before=cutoff, status_ids=ids)


@pytest.fixture
def store_connection():
    """Provide empty stores and zones tables on a fresh SQLite connection."""
    engine = create_engine("sqlite+pysqlite:///:memory:")
    try:
        with engine.begin() as connection:
            connection.exec_driver_sql(
                "CREATE TABLE stores (id INTEGER NOT NULL, city TEXT NOT NULL, store_name TEXT NOT NULL)"
            )
            connection.exec_driver_sql(
                "CREATE TABLE zones (id INTEGER NOT NULL, store_id INTEGER NOT NULL, zone_name TEXT NOT NULL)"
            )
            yield connection
    finally:
        engine.dispose()


@pytest.fixture
def client_connection(store_connection):
    """Add an empty clients table to the in-memory test database."""
    store_connection.exec_driver_sql(
        """
        CREATE TABLE clients (
            id INTEGER NOT NULL,
            preferred_store_id INTEGER,
            registration_date DATE,
            churned BOOLEAN
        )
        """
    )
    return store_connection


@pytest.fixture
def reference_connection(store_connection):
    """Add empty assortment, product, and courier tables."""
    store_connection.exec_driver_sql("CREATE TABLE assortment (store_id INTEGER NOT NULL, product_id INTEGER NOT NULL)")
    store_connection.exec_driver_sql(
        """
        CREATE TABLE products (
            id INTEGER NOT NULL,
            unit_type TEXT NOT NULL,
            price NUMERIC(10, 2) NOT NULL,
            chance NUMERIC(4, 2) NOT NULL,
            valid_from DATE NOT NULL,
            valid_to DATE
        )
        """
    )
    store_connection.exec_driver_sql(
        """
        CREATE TABLE delivery_resource (
            id INTEGER NOT NULL,
            store_id INTEGER NOT NULL,
            delivery_type_id INTEGER NOT NULL,
            active_flag BOOLEAN NOT NULL
        )
        """
    )
    return store_connection


def test_load_stores_orders_stores_and_zones_by_id(store_connection):
    """Store and zone IDs determine the order regardless of insert order."""
    store_connection.exec_driver_sql(
        "INSERT INTO stores (id, city, store_name) VALUES (42, 'Pecs', 'South'), (7, 'Gyor', 'North')"
    )
    store_connection.exec_driver_sql(
        "INSERT INTO zones (id, store_id, zone_name) VALUES (103, 42, 'West'), (101, 42, 'East'), (201, 7, 'Central')"
    )

    stores = load_stores(store_connection, "main")

    assert stores == [
        Store(id=7, name="North", city="Gyor", zone_ids=(201,)),
        Store(id=42, name="South", city="Pecs", zone_ids=(101, 103)),
    ]


def test_load_stores_rejects_store_without_zones(store_connection):
    """A store with no delivery zones raises an error that names the store."""
    store_connection.exec_driver_sql("INSERT INTO stores (id, city, store_name) VALUES (42, 'Pecs', 'South')")

    with pytest.raises(ValueError, match=r"Store 42 has no delivery zones"):
        load_stores(store_connection, "main")


def test_load_stores_returns_empty_list_when_no_stores_exist(store_connection):
    """Empty source tables produce an empty list."""
    assert load_stores(store_connection, "main") == []


def test_read_stores_uses_read_only_transaction_and_disposes_engine(monkeypatch):
    """The reader receives a read-only connection and the engine is disposed."""
    database = DatabaseSettings(
        _env_file=None,
        DATABASE_URL="postgresql+psycopg://demo:fake@db.example.invalid:5432/test_dev",
        PGPORT=5432,
        SCHEMA_INIT="ampere_source",
    )
    engine = MagicMock()
    connection = engine.begin.return_value.__enter__.return_value
    expected = [Store(id=42, name="South", city="Pecs", zone_ids=(101, 103))]

    def fake_load_stores(actual_connection, schema):
        assert actual_connection is connection
        assert schema == "ampere_source"
        connection.exec_driver_sql.assert_called_once_with("SET TRANSACTION READ ONLY")
        return expected

    create_engine_mock = MagicMock(return_value=engine)
    monkeypatch.setattr(readers, "create_engine", create_engine_mock)
    monkeypatch.setattr(readers, "load_stores", fake_load_stores)

    assert read_stores(database) == expected
    create_engine_mock.assert_called_once_with(database.sqlalchemy_url())
    engine.dispose.assert_called_once_with()


def test_load_active_clients_filters_and_orders_clients(client_connection):
    """Return only active clients in ID order with typed registration dates."""
    client_connection.exec_driver_sql(
        """
        INSERT INTO clients (id, preferred_store_id, registration_date, churned)
        VALUES (42, 7, '2026-01-02', 0),
               (7, 42, '2026-01-01', 0),
               (9, 7, '2026-01-01', 1),
               (11, 7, '2026-01-01', NULL)
        """
    )
    expected = pl.DataFrame(
        [(7, 42, date(2026, 1, 1)), (42, 7, date(2026, 1, 2))],
        schema=ACTIVE_CLIENTS_SCHEMA,
        orient="row",
    )

    assert_frame_equal(load_active_clients(client_connection, "main"), expected)


def test_load_active_clients_returns_typed_empty_frame(client_connection):
    """Keep the expected column types when all clients are churned."""
    client_connection.exec_driver_sql(
        "INSERT INTO clients (id, preferred_store_id, registration_date, churned) VALUES (9, 7, '2026-01-01', 1)"
    )

    frame = load_active_clients(client_connection, "main")

    assert frame.is_empty()
    assert frame.schema == ACTIVE_CLIENTS_SCHEMA


def test_load_assortment_joins_product_details_in_order(reference_connection):
    """Return joined product details sorted by store and product ID."""
    reference_connection.exec_driver_sql(
        """
        INSERT INTO products (id, unit_type, price, chance, valid_from, valid_to)
        VALUES (5, 'units', 12.30, 0.25, '2026-01-01', NULL),
               (3, 'weight', 6.50, 0.75, '2026-01-01', '2026-04-01')
        """
    )
    reference_connection.exec_driver_sql("INSERT INTO assortment (store_id, product_id) VALUES (42, 5), (7, 5), (7, 3)")
    expected = pl.DataFrame(
        [
            (7, 3, "weight", Decimal("6.50"), 0.75, date(2026, 1, 1), date(2026, 4, 1)),
            (7, 5, "units", Decimal("12.30"), 0.25, date(2026, 1, 1), None),
            (42, 5, "units", Decimal("12.30"), 0.25, date(2026, 1, 1), None),
        ],
        schema=ASSORTMENT_SCHEMA,
        orient="row",
    )

    assert_frame_equal(load_assortment(reference_connection, "main"), expected)


def test_load_couriers_filters_inactive_and_sorts_by_store_and_courier(reference_connection):
    """Exclude inactive couriers and sort by store and courier ID."""
    reference_connection.exec_driver_sql(
        """
        INSERT INTO delivery_resource (id, store_id, delivery_type_id, active_flag)
        VALUES (5, 42, 2, 1), (103, 7, 1, 1), (101, 7, 1, 0), (102, 7, 2, 1)
        """
    )
    expected = pl.DataFrame(
        [(102, 7, 2, True), (103, 7, 1, True), (5, 42, 2, True)],
        schema=COURIERS_SCHEMA,
        orient="row",
    )

    assert_frame_equal(load_couriers(reference_connection, "main"), expected)


def test_load_assortment_returns_typed_empty_frame(reference_connection):
    """An empty catalog retains the assortment schema."""
    frame = load_assortment(reference_connection, "main")

    assert frame.is_empty()
    assert frame.schema == ASSORTMENT_SCHEMA


def test_load_couriers_returns_typed_empty_frame(reference_connection):
    """A store with only inactive couriers returns a typed empty frame."""
    reference_connection.exec_driver_sql(
        """
        INSERT INTO delivery_resource (id, store_id, delivery_type_id, active_flag)
        VALUES (101, 7, 1, 0)
        """
    )
    frame = load_couriers(reference_connection, "main")

    assert frame.is_empty()
    assert frame.schema == COURIERS_SCHEMA


def test_load_reference_snapshot_combines_reader_outputs(store_connection, client_connection, reference_connection):
    """Put the output of each reader in the corresponding snapshot field."""
    store_connection.exec_driver_sql("INSERT INTO stores (id, city, store_name) VALUES (42, 'Pecs', 'South')")
    store_connection.exec_driver_sql("INSERT INTO zones (id, store_id, zone_name) VALUES (7, 42, 'West')")
    store_connection.exec_driver_sql(
        "INSERT INTO clients (id, preferred_store_id, registration_date, churned) VALUES (101, 42, '2026-01-01', 0)"
    )
    store_connection.exec_driver_sql(
        "INSERT INTO products (id, unit_type, price, chance, valid_from, valid_to) VALUES (5, 'units', 12.30, 0.25, '2026-01-01', NULL)"
    )
    store_connection.exec_driver_sql("INSERT INTO assortment (store_id, product_id) VALUES (42, 5)")
    store_connection.exec_driver_sql(
        "INSERT INTO delivery_resource (id, store_id, delivery_type_id, active_flag) VALUES (103, 42, 2, 1)"
    )

    snapshot = load_reference_snapshot(store_connection, "main")

    assert snapshot.stores == [Store(id=42, name="South", city="Pecs", zone_ids=(7,))]
    assert snapshot.active_clients.select("client_ref", "preferred_store_id").rows() == [(101, 42)]
    assert snapshot.assortment.select("store_id", "product_id").rows() == [(42, 5)]
    assert snapshot.couriers.select("courier_id", "store_id").rows() == [(103, 42)]


def test_read_reference_snapshot_sets_transaction_mode_and_disposes_engine(monkeypatch):
    """Use a repeatable-read, read-only connection and dispose the engine."""
    database = DatabaseSettings(
        _env_file=None,
        DATABASE_URL="postgresql+psycopg://demo:fake@db.example.invalid:5432/test_dev",
        PGPORT=5432,
        SCHEMA_INIT="ampere_source",
    )
    engine = MagicMock()

    connection = engine.begin.return_value.__enter__.return_value
    expected = ReferenceSnapshot(
        stores=[],
        active_clients=empty_active_clients(),
        assortment=empty_assortment(),
        couriers=empty_couriers(),
    )

    def fake_load_snapshot(actual_connection, schema):
        assert actual_connection is connection
        assert schema == "ampere_source"
        connection.exec_driver_sql.assert_called_once_with("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        return expected

    create_engine_mock = MagicMock(return_value=engine)
    monkeypatch.setattr(readers, "create_engine", create_engine_mock)
    monkeypatch.setattr(readers, "load_reference_snapshot", fake_load_snapshot)

    assert read_reference_snapshot(database) is expected
    create_engine_mock.assert_called_once_with(database.sqlalchemy_url())
    engine.begin.assert_called_once_with()
    engine.dispose.assert_called_once_with()


def test_build_initial_store_states_partitions_reference_frames():
    """Assign rows to their actual store IDs and preserve client order."""
    day = date(2026, 1, 1)
    north = Store(id=7, name="North", city="Gyor", zone_ids=(1,))
    south = Store(id=42, name="South", city="Pecs", zone_ids=(2,))
    snapshot = ReferenceSnapshot(
        stores=[north, south],
        active_clients=pl.DataFrame(
            [(101, 42, day), (102, 7, day), (103, 42, day), (104, None, day)],
            schema=ACTIVE_CLIENTS_SCHEMA,
            orient="row",
        ),
        assortment=pl.DataFrame(
            [
                (7, 3, "weight", Decimal("6.50"), 0.75, day, None),
                (42, 5, "units", Decimal("12.30"), 0.25, day, None),
            ],
            schema=ASSORTMENT_SCHEMA,
            orient="row",
        ),
        couriers=pl.DataFrame(
            [(201, 7, 1, True), (301, 42, 2, True)],
            schema=COURIERS_SCHEMA,
            orient="row",
        ),
    )

    states = build_initial_store_states(snapshot)

    assert set(states) == {7, 42}
    assert states[7].store is north
    assert states[42].store is south
    assert states[7].active_clients["client_ref"].to_list() == [102]
    assert states[42].active_clients["client_ref"].to_list() == [101, 103]
    assert states[7].assortment["product_id"].to_list() == [3]
    assert states[42].assortment["product_id"].to_list() == [5]
    assert states[7].couriers["courier_id"].to_list() == [201]
    assert states[42].couriers["courier_id"].to_list() == [301]


def test_build_initial_store_states_preserves_empty_frame_schemas():
    """Give stores without reference rows independent typed state."""
    snapshot = ReferenceSnapshot(
        stores=[
            Store(id=7, name="North", city="Gyor", zone_ids=(1,)),
            Store(id=42, name="South", city="Pecs", zone_ids=(2,)),
        ],
        active_clients=empty_active_clients(),
        assortment=empty_assortment(),
        couriers=empty_couriers(),
    )

    states = build_initial_store_states(snapshot)

    assert set(states) == {7, 42}
    frames_and_schemas = (
        (states[42].active_clients, ACTIVE_CLIENTS_SCHEMA),
        (states[42].assortment, ASSORTMENT_SCHEMA),
        (states[42].couriers, COURIERS_SCHEMA),
        (states[42].open_orders, OPEN_ORDERS_SCHEMA),
        (states[42].pending_payments, PENDING_PAYMENTS_SCHEMA),
        (states[42].courier_calendar, COURIER_CALENDAR_SCHEMA),
    )
    for frame, schema in frames_and_schemas:
        assert frame.is_empty()
        assert frame.schema == schema

    assert states[7].open_orders is not states[42].open_orders
    assert states[7].pending_payments is not states[42].pending_payments
    assert states[7].courier_calendar is not states[42].courier_calendar
