"""Load PostgreSQL reference data and business-date boundary state.

Use connection-based loaders inside an existing transaction or the read wrappers
to open a read-only transaction.
"""

from collections.abc import Mapping
from datetime import date, datetime, time, timedelta
from itertools import groupby

from sqlalchemy import (
    DateTime,
    Float,
    column,
    select,
    table,
    create_engine,
    Boolean,
    Date,
    Numeric,
    case,
    cast,
    func,
    inspect,
    union_all,
)
from sqlalchemy.engine import Connection
from sqlalchemy.sql.selectable import CTE

from ampere_generator.domain.schemas import (
    ACTIVE_CLIENTS_SCHEMA,
    ASSORTMENT_SCHEMA,
    COURIERS_SCHEMA,
    OPEN_ORDERS_SNAPSHOT_SCHEMA,
    PENDING_PAYMENTS_SNAPSHOT_SCHEMA,
    empty_active_clients,
    empty_assortment,
    empty_couriers,
    empty_open_orders,
    empty_pending_payments,
    empty_courier_calendar,
)
from ampere_generator.settings import DatabaseSettings
from ampere_generator.domain.models import Store, StoreState
from ampere_generator.simulation.status import STATUS_STAGES, ordered_status_ids
from contextlib import contextmanager

import polars as pl
from dataclasses import dataclass, field


@dataclass(frozen=True, slots=True)
class ReferenceSnapshot:
    """Reference records loaded together for a generator run.

    Attributes:
        stores: Stores and their delivery zones.
        active_clients: Active clients across stores.
        assortment: Sellable products and their store prices.
        couriers: Couriers and their delivery types.
    """

    stores: list[Store]
    active_clients: pl.DataFrame
    assortment: pl.DataFrame
    couriers: pl.DataFrame


@dataclass(frozen=True, slots=True)
class StoreDaySnapshot:
    """Store states and lifecycle data at a business-date boundary.

    Attributes:
        states: Store states keyed by store ID.
        status_ids: Lifecycle status IDs keyed by name.
        resume_at_by_store: Latest simulated timestamp by store for supplemental
            runs.
    """

    states: dict[int, StoreState]
    status_ids: dict[str, int]
    resume_at_by_store: dict[int, datetime] = field(default_factory=dict)


@contextmanager
def managed_engine(database: DatabaseSettings):
    """Open a PostgreSQL engine for use in a with statement.

    Args:
        database: Resolved PostgreSQL connection settings.

    Returns:
        Context manager that provides the engine and disposes it on exit.
    """
    engine = create_engine(database.sqlalchemy_url())
    try:
        yield engine
    finally:
        engine.dispose()


def load_stores(connection: Connection, schema: str) -> list[Store]:
    """Load stores and their delivery zones in stable ID order.

    Args:
        connection: Open connection for source queries.
        schema: Schema containing the source tables.

    Returns:
        Stores with their associated delivery zone IDs.
    """
    stores = table("stores", column("id"), column("store_name"), column("city"), schema=schema)
    zones = table("zones", column("id"), column("store_id"), schema=schema)
    statement = (
        select(
            stores.c.id.label("store_id"),
            stores.c.store_name,
            stores.c.city,
            zones.c.id.label("zone_id"),
        )
        .select_from(stores.outerjoin(zones, stores.c.id == zones.c.store_id))
        .order_by(stores.c.id, zones.c.id)
    )
    rows = connection.execute(statement).mappings().all()

    result: list[Store] = []
    for store_id, store_rows in groupby(rows, key=lambda row: row["store_id"]):
        group = list(store_rows)
        first = group[0]
        zone_ids = tuple(row["zone_id"] for row in group)
        if None in zone_ids:
            raise ValueError(f"Store {store_id} has no delivery zones")
        result.append(Store(id=store_id, name=first["store_name"], city=first["city"], zone_ids=zone_ids))

    return result


def read_stores(database: DatabaseSettings) -> list[Store]:
    """Read the configured stores in a read-only transaction.

    Args:
        database: Resolved PostgreSQL connection settings.

    Returns:
        Stores with their associated delivery zone IDs.
    """
    with managed_engine(database) as engine:
        with engine.begin() as connection:
            connection.exec_driver_sql("SET TRANSACTION READ ONLY")
            return load_stores(connection, database.schema_name)


def load_active_clients(connection: Connection, schema: str) -> pl.DataFrame:
    """Load active clients in stable ID order.

    Args:
        connection: Open connection for source queries.
        schema: Schema containing the source tables.

    Returns:
        Typed frame of active client IDs, preferred stores, and registration
        dates.
    """
    clients = table(
        "clients",
        column("id"),
        column("preferred_store_id"),
        column("registration_date", Date()),
        column("churned", Boolean()),
        schema=schema,
    )

    statement = (
        select(
            clients.c.id.label("client_ref"),
            clients.c.preferred_store_id,
            clients.c.registration_date,
        )
        .where(clients.c.churned.is_(False))
        .order_by(clients.c.id)
    )

    rows = connection.execute(statement).all()
    if not rows:
        return empty_active_clients()
    else:
        return pl.DataFrame(rows, schema=ACTIVE_CLIENTS_SCHEMA, orient="row")


def load_assortment(connection: Connection, schema: str) -> pl.DataFrame:
    """Load products available in each store.

    Args:
        connection: Open connection for source queries.
        schema: Schema containing the source tables.

    Returns:
        Typed assortment frame with product and pricing information.
    """
    assortment = table("assortment", column("store_id"), column("product_id"), schema=schema)
    products = table(
        "products",
        column("id"),
        column("unit_type"),
        column("price", Numeric(10, 2)),
        column("chance"),
        column("valid_from", Date()),
        column("valid_to", Date()),
        schema=schema,
    )
    product_key = products.c.id
    if any(col["name"] == "product_key" for col in inspect(connection).get_columns("products", schema=schema)):
        products.append_column(column("product_key"))
        product_key = func.coalesce(products.c.product_key, products.c.id)

    statement = (
        select(
            assortment.c.store_id,
            assortment.c.product_id,
            products.c.unit_type,
            products.c.price,
            cast(products.c.chance, Float).label("selection_weight"),
            products.c.valid_from,
            products.c.valid_to,
        )
        .select_from(assortment.join(products, assortment.c.product_id == product_key))
        .order_by(assortment.c.store_id, assortment.c.product_id, products.c.valid_from)
    )

    rows = connection.execute(statement).all()
    if not rows:
        return empty_assortment()
    else:
        return pl.DataFrame(rows, schema=ASSORTMENT_SCHEMA, orient="row")


def load_couriers(connection: Connection, schema: str) -> pl.DataFrame:
    """Load courier reference records in stable ID order.

    Args:
        connection: Open connection for source queries.
        schema: Schema containing the source tables.

    Returns:
        Typed courier frame with store, delivery type, and active status.
    """
    couriers = table(
        "delivery_resource",
        column("id"),
        column("store_id"),
        column("delivery_type_id"),
        column("active_flag", Boolean()),
        schema=schema,
    )

    statement = (
        select(
            couriers.c.id.label("courier_id"),
            couriers.c.store_id,
            couriers.c.delivery_type_id,
            couriers.c.active_flag,
        )
        .where(couriers.c.active_flag.is_(True))
        .order_by(couriers.c.store_id, couriers.c.id)
    )

    rows = connection.execute(statement).all()
    if not rows:
        return empty_couriers()
    else:
        return pl.DataFrame(
            rows,
            schema=COURIERS_SCHEMA,
            orient="row",
        )


def load_order_status_ids(connection: Connection, schema: str) -> dict[str, int]:
    """Load source lifecycle statuses keyed by normalized name.

    Args:
        connection: Open connection for source queries.
        schema: Schema containing the source tables.

    Returns:
        Mapping of status names to PostgreSQL identifiers.

    Raises:
        ValueError: Two status rows normalize to the same name.
    """
    statuses = table("order_statuses", column("id"), column("order_status"), schema=schema)
    required_names = {name for name, _ in STATUS_STAGES}
    status_ids = {}
    for status_id, name in connection.execute(select(statuses.c.id, statuses.c.order_status)):
        normalized = name.strip().lower()
        if normalized in required_names:
            if normalized in status_ids:
                raise ValueError(f"Duplicate order status name {normalized!r}")
            status_ids[normalized] = status_id
    ordered_status_ids(status_ids)
    return status_ids


def load_open_orders(
    connection: Connection,
    schema: str,
    *,
    before: datetime,
    status_ids: Mapping[str, int],
) -> pl.DataFrame:
    """Load unfinished orders and lifecycle evidence at a cutoff.

    Args:
        connection: Open connection for source queries.
        schema: Schema containing the source tables.
        before: Exclusive cutoff for lifecycle events.
        status_ids: Source lifecycle IDs keyed by normalized name.

    Returns:
        Typed order snapshot with the status and tracking evidence available at
        the cutoff.

    Raises:
        ValueError: Persisted order data is missing or inconsistent.
    """
    orders = _open_order_status(schema, before, ordered_status_ids(status_ids))
    tracking = table(
        "delivery_tracking",
        column("order_id"),
        column("courier_id"),
        column("assigned_at", DateTime()),
        column("picked_up_at", DateTime()),
        schema=schema,
    )
    couriers = table("delivery_resource", column("id"), column("store_id"), column("delivery_type_id"), schema=schema)
    statement = (
        select(
            orders,
            couriers.c.delivery_type_id.label("courier_delivery_type_id"),
            tracking.c.courier_id,
            tracking.c.assigned_at,
            case((tracking.c.picked_up_at < before, tracking.c.picked_up_at)).label("picked_up_at"),
            couriers.c.store_id.label("courier_store_id"),
        )
        .select_from(
            orders.outerjoin(
                tracking, (orders.c.order_ref == tracking.c.order_id) & (tracking.c.assigned_at < before)
            ).outerjoin(couriers, couriers.c.id == tracking.c.courier_id)
        )
        .order_by(orders.c.store_id, orders.c.order_ref)
    )
    rows = connection.execute(statement).mappings().all()
    if not rows:
        return pl.DataFrame(schema=OPEN_ORDERS_SNAPSHOT_SCHEMA)
    if len({row["order_ref"] for row in rows}) != len(rows) or any(row["order_row_count"] > 1 for row in rows):
        raise ValueError("Expected one open-order snapshot row per order")
    for row in rows:
        if row["store_id"] is None:
            raise ValueError(f"Open order {row['order_ref']} has no store")
        if row["arrival_at"] is None:
            raise ValueError(f"Open order {row['order_ref']} has no created event")
        if row["delivery_type_id"] is None:
            raise ValueError(f"Open order {row['order_ref']} has no delivery type")
        if row["courier_id"] is not None and (
            row["courier_store_id"] != row["store_id"] or row["delivery_type_id"] != row["courier_delivery_type_id"]
        ):
            raise ValueError(f"Open order {row['order_ref']} has no courier matching its store and delivery type")
    return pl.from_dicts(rows, schema=OPEN_ORDERS_SNAPSHOT_SCHEMA)


def _open_order_status(schema: str, before: datetime, status_ids: tuple[int, ...]) -> CTE:
    """Build the SQL query for the latest status of each open order.

    Args:
        schema: Schema containing the source tables.
        before: Exclusive cutoff for lifecycle events.
        status_ids: Status identifiers in lifecycle order.

    Returns:
        Common table expression with one status per unfinished order.
    """
    created, packing, _, delivered = status_ids
    orders = table(
        "orders",
        column("id"),
        column("store_id"),
        column("delivery_type_id"),
        column("order_date", Date()),
        column("total_amount", Numeric(12, 4)),
        schema=schema,
    )
    history = table(
        "order_status_history",
        column("order_id"),
        column("order_status_id"),
        column("status_datetime", DateTime()),
        schema=schema,
    )
    occurred = history.c.status_datetime < before
    supported = history.c.order_status_id.in_(status_ids)
    per_order = select(history.c.order_id).where(history.c.order_id == orders.c.id, occurred)
    candidates = (
        select(
            orders.c.id.label("order_ref"),
            orders.c.store_id,
            orders.c.order_date,
            orders.c.delivery_type_id,
            orders.c.total_amount,
            func.count().over(partition_by=orders.c.id).label("order_row_count"),
        )
        .where(
            per_order.where(supported).exists(),
            ~per_order.where(history.c.order_status_id == delivered).exists(),
        )
        .cte("open_order_candidates")
    )
    partition = history.c.order_id
    status_rank = case({status_id: rank for rank, status_id in enumerate(status_ids)}, value=history.c.order_status_id)
    ranked = (
        select(
            candidates,
            history.c.order_status_id.label("last_status_code"),
            history.c.status_datetime.label("last_status_at"),
            func.min(case((history.c.order_status_id == created, history.c.status_datetime)))
            .over(partition_by=partition)
            .label("arrival_at"),
            func.max(case((history.c.order_status_id == packing, history.c.status_datetime)))
            .over(partition_by=partition)
            .label("packed_at"),
            func.row_number()
            .over(partition_by=partition, order_by=(history.c.status_datetime.desc(), status_rank.desc()))
            .label("status_position"),
        )
        .select_from(candidates.join(history, candidates.c.order_ref == history.c.order_id))
        .where(occurred, supported)
        .subquery()
    )
    return select(ranked).where(ranked.c.status_position == 1).cte("open_order_status")


def load_pending_payments(
    connection: Connection,
    schema: str,
    *,
    before: datetime,
    delivered_status_id: int,
) -> pl.DataFrame:
    """Load unpaid orders and delivery evidence at a cutoff.

    Args:
        connection: Open connection for source queries.
        schema: Schema containing the source tables.
        before: Exclusive cutoff for delivery events.
        delivered_status_id: Source ID of the delivered status.

    Returns:
        Typed frame of unpaid payments with delivery dates where available.

    Raises:
        ValueError: Persisted payments contain duplicate references or lack an
            associated store.
    """
    payments = table(
        "payments",
        column("order_id"),
        column("method"),
        column("amount", Numeric(12, 4)),
        column("payment_status"),
        column("payment_date", Date()),
        schema=schema,
    )
    orders = table("orders", column("id"), column("store_id"), schema=schema)
    history = table(
        "order_status_history",
        column("order_id"),
        column("order_status_id"),
        column("status_datetime", DateTime()),
        schema=schema,
    )
    pending = (
        select(
            orders.c.store_id,
            payments.c.order_id.label("order_ref"),
            payments.c.method,
            payments.c.amount,
            payments.c.payment_status,
            payments.c.payment_date.label("scheduled_date"),
        )
        .select_from(payments.outerjoin(orders, payments.c.order_id == orders.c.id))
        .where(payments.c.payment_status == "unpaid")
        .cte("pending_payments")
    )
    deliveries = (
        select(history.c.order_id, func.max(history.c.status_datetime).label("delivered_at"))
        .where(
            history.c.order_status_id == delivered_status_id,
            history.c.status_datetime < before,
            history.c.order_id.in_(select(pending.c.order_ref)),
        )
        .group_by(history.c.order_id)
        .subquery()
    )
    statement = (
        select(pending, deliveries.c.delivered_at)
        .select_from(pending.outerjoin(deliveries, pending.c.order_ref == deliveries.c.order_id))
        .order_by(pending.c.store_id, pending.c.order_ref)
    )
    rows = connection.execute(statement).all()
    if not rows:
        return pl.DataFrame(schema=PENDING_PAYMENTS_SNAPSHOT_SCHEMA)

    snapshot = pl.DataFrame(
        rows,
        schema={
            name: pl.Datetime("us") if name == "delivered_on" else dtype
            for name, dtype in PENDING_PAYMENTS_SNAPSHOT_SCHEMA.items()
        },
        orient="row",
    )
    if snapshot["store_id"].null_count():
        raise ValueError("Pending payment has no associated order store")
    if snapshot["order_ref"].n_unique() != snapshot.height:
        raise ValueError("Expected at most one unpaid payment per order")
    return snapshot.with_columns(pl.col("delivered_on").dt.date())


def load_reference_snapshot(connection: Connection, schema: str) -> ReferenceSnapshot:
    """Load the reference data needed to initialize store state.

    Args:
        connection: Open connection for the caller's snapshot transaction.
        schema: Schema containing the source tables.

    Returns:
        Stores, active clients, assortment, and courier reference frames.
    """
    stores = load_stores(connection, schema)
    active_clients = load_active_clients(connection, schema)
    assortment = load_assortment(connection, schema)
    couriers = load_couriers(connection, schema)

    return ReferenceSnapshot(
        stores=stores,
        active_clients=active_clients,
        assortment=assortment,
        couriers=couriers,
    )


def read_reference_snapshot(database: DatabaseSettings) -> ReferenceSnapshot:
    """Read reference data through a read-only transaction.

    Args:
        database: Resolved PostgreSQL connection settings.

    Returns:
        Stores and reference frames loaded through one connection.
    """
    with managed_engine(database) as engine:
        with engine.begin() as connection:
            connection.exec_driver_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            return load_reference_snapshot(connection, database.schema_name)


def build_initial_store_states(snapshot: ReferenceSnapshot) -> dict[int, StoreState]:
    """Build per-store state before loading unfinished work.

    Args:
        snapshot: Stores and reference frames from the source database.

    Returns:
        State keyed by store ID, with typed empty frames for unfinished work.
    """
    clients_by_store = snapshot.active_clients.partition_by(["preferred_store_id"], as_dict=True, maintain_order=True)
    assortment_by_store = snapshot.assortment.partition_by(["store_id"], as_dict=True, maintain_order=True)
    couriers_by_store = snapshot.couriers.partition_by(["store_id"], as_dict=True, maintain_order=True)

    states: dict[int, StoreState] = {}

    for store in snapshot.stores:
        key = (store.id,)
        clients = clients_by_store[key] if key in clients_by_store else empty_active_clients()
        assortment = assortment_by_store[key] if key in assortment_by_store else empty_assortment()
        couriers = couriers_by_store[key] if key in couriers_by_store else empty_couriers()

        state = StoreState(
            store=store,
            active_clients=clients,
            assortment=assortment,
            couriers=couriers,
            open_orders=empty_open_orders(),
            pending_payments=empty_pending_payments(),
            courier_calendar=empty_courier_calendar(),
        )
        states[store.id] = state
    return states


def load_store_day_snapshot(
    connection: Connection, schema: str, day: date, *, supplemental: bool = False
) -> StoreDaySnapshot:
    """Load the state needed at a business-date boundary.

    Args:
        connection: Open connection in the caller's transaction.
        schema: Schema containing the source tables.
        day: Business date whose starting state is needed.
        supplemental: Whether to resume after existing work on the same date.

    Returns:
        Store states, lifecycle IDs, and any supplemental resume timestamps.

    Raises:
        ValueError: Persisted orders or payments refer to a store outside the
            snapshot.
    """
    day_start = datetime.combine(day, time.min)
    before = day_start + timedelta(days=1) if supplemental else day_start
    states = build_initial_store_states(load_reference_snapshot(connection, schema))
    status_ids = load_order_status_ids(connection, schema)
    open_orders = load_open_orders(connection, schema, before=before, status_ids=status_ids)
    pending_payments = load_pending_payments(
        connection, schema, before=before, delivered_status_id=status_ids["delivered"]
    )

    for (store_id,), orders in open_orders.partition_by("store_id", as_dict=True, maintain_order=True).items():
        if store_id not in states:
            raise ValueError(f"Open orders refer to unknown store {store_id}")
        states[store_id].open_orders = orders.drop("store_id")

    for (store_id,), payments in pending_payments.partition_by("store_id", as_dict=True, maintain_order=True).items():
        if store_id not in states:
            raise ValueError(f"Pending payments refer to unknown store {store_id}")
        states[store_id].pending_payments = payments.drop("store_id")

    resume_at_by_store = load_store_resume_times(connection, schema, day_start, before) if supplemental else {}
    return StoreDaySnapshot(states=states, status_ids=status_ids, resume_at_by_store=resume_at_by_store)


def load_store_resume_times(
    connection: Connection, schema: str, day_start: datetime, day_end: datetime
) -> dict[int, datetime]:
    """Find the last committed activity for each store within a date.

    Args:
        connection: Open connection for source queries.
        schema: Schema containing the source tables.
        day_start: Inclusive lower timestamp bound.
        day_end: Exclusive upper timestamp bound.

    Returns:
        Latest order or tracking milestone timestamp keyed by store ID.
    """
    orders = table("orders", column("id"), column("store_id"), schema=schema)
    history = table("order_status_history", column("order_id"), column("status_datetime", DateTime()), schema=schema)
    tracking = table(
        "delivery_tracking",
        column("order_id"),
        column("assigned_at", DateTime()),
        column("picked_up_at", DateTime()),
        column("delivered_at", DateTime()),
        schema=schema,
    )
    events = union_all(
        select(history.c.order_id, history.c.status_datetime.label("occurred_at")).where(
            history.c.status_datetime >= day_start, history.c.status_datetime < day_end
        ),
        *(
            select(tracking.c.order_id, timestamp.label("occurred_at")).where(
                timestamp >= day_start, timestamp < day_end
            )
            for timestamp in (tracking.c.assigned_at, tracking.c.picked_up_at, tracking.c.delivered_at)
        ),
    ).subquery()
    statement = (
        select(orders.c.store_id, func.max(events.c.occurred_at))
        .select_from(orders.join(events, orders.c.id == events.c.order_id))
        .group_by(orders.c.store_id)
    )
    return dict(connection.execute(statement).all())
