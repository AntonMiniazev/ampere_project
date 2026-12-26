"""Apply ordered business mutations and resolve generated PostgreSQL IDs.

The caller owns the outer transaction. Savepoints keep related writes and
reference updates consistent.
"""

from collections.abc import Callable, Iterable
from dataclasses import dataclass, field, replace

import polars as pl
from psycopg import sql
from sqlalchemy import (
    Boolean,
    Column,
    Date,
    DateTime,
    Identity,
    Integer,
    MetaData,
    Numeric,
    SmallInteger,
    String,
    Table,
    column,
    values,
)
from sqlalchemy.engine import Connection
from sqlalchemy.sql.dml import Update
from sqlalchemy.sql.selectable import TableClause

from ampere_generator.domain.changes import Mutation, Operation, StoreDayResult
from ampere_generator.simulation.tracking import ASSIGNED, DELIVERED, PICKED_UP


@dataclass(slots=True)
class WriteReferences:
    """Maps from temporary logical references to PostgreSQL IDs.

    Attributes:
        client_ids: Persisted client IDs keyed by temporary reference.
        order_ids: Persisted order IDs keyed by temporary reference.
    """
    client_ids: dict[int, int] = field(default_factory=dict)
    order_ids: dict[int, int] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class WrittenRows:
    """A chunk of PostgreSQL row images from one mutation.

    Attributes:
        table: Business table written by the mutation.
        operation: Operation applied to the rows.
        rows: Database row images in write order.
    """

    table: str
    operation: Operation
    rows: tuple[dict[str, object], ...]


type RowCapture = Callable[[WrittenRows], None]


def ensure_on_delivery_status(connection: Connection, schema: str) -> None:
    """Seed On delivery in an existing v2 schema within its write transaction.

    Args:
        connection: Connection in the caller's source transaction.
        schema: Schema that owns the source status dictionary.
    """
    target = f"{connection.dialect.identifier_preparer.quote_schema(schema)}.order_statuses"
    connection.exec_driver_sql(f"""
        INSERT INTO {target} (id, order_status)
        SELECT (SELECT GREATEST(COALESCE(max(id), 0), 4) + 1 FROM {target}), 'On delivery'
        WHERE NOT EXISTS (SELECT 1 FROM {target} WHERE lower(trim(order_status)) = 'on delivery')
        ON CONFLICT DO NOTHING
    """)


def apply_store_day(
    connection: Connection,
    schema: str,
    result: StoreDayResult,
    references: WriteReferences,
    *,
    batch_size: int,
    capture: RowCapture | None = None,
) -> WriteReferences:
    """Write one store day's changes inside a savepoint.

    Resolve client and order references as their generated IDs become available.
    Return the updated maps only after all writes succeed, leaving transaction
    commit to the caller. Captured rows remain provisional until that
    transaction commits.

    Args:
        connection: Connection in the caller's transaction.
        schema: Schema containing the business tables.
        result: Ordered mutations produced for the store date.
        references: Known mappings of temporary references to PostgreSQL IDs.
        batch_size: Maximum number of rows per SQL statement batch.
        capture: Optional callback receiving provisional PostgreSQL row images.

    Returns:
        Updated reference maps for subsequent store-day writes.
    """
    return apply_store_mutations(
        connection, schema, result.mutations, references, batch_size=batch_size, capture=capture
    )


def consolidate_day(groups: Iterable[tuple[Mutation, ...]]) -> tuple[Mutation, ...]:
    """Combine stores by dependency phase, preserving store and row order within a date."""
    phases: dict[int, list[Mutation]] = {}
    for group in groups:
        for mutation in group:
            phases.setdefault(mutation.phase, []).append(mutation)
    result = []
    for phase in sorted(phases):
        changes = phases[phase]
        first = changes[0]
        if any((m.table, m.operation) != (first.table, first.operation) for m in changes):
            raise ValueError(f"Incompatible mutations in phase {phase}")
        result.append(replace(first, rows=pl.concat([m.rows for m in changes])))
    return tuple(result)


def apply_store_mutations(
    connection: Connection,
    schema: str,
    mutations: tuple[Mutation, ...],
    references: WriteReferences,
    *,
    batch_size: int,
    capture: RowCapture | None = None,
) -> WriteReferences:
    """Apply dependency-ordered mutations for one or more stores inside a savepoint.

    Args:
        connection: Connection in the caller's transaction.
        schema: Schema containing the business tables.
        mutations: Changes ordered by their business dependencies.
        references: Existing client and order reference maps.
        batch_size: Maximum number of rows per SQL statement batch.
        capture: Optional callback receiving provisional PostgreSQL row images.

    Returns:
        Updated reference maps, with the supplied maps preserved.
    """
    if not schema:
        raise ValueError("Store-day writes require a source schema")
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")

    updated = WriteReferences(
        client_ids=references.client_ids.copy(),
        order_ids=references.order_ids.copy(),
    )
    tables = _source_tables(schema)
    clients = tables["clients"]
    orders = tables["orders"]
    order_dates = pl.DataFrame(schema={"order_ref": pl.Int64, "order_date": pl.Date})
    with connection.begin_nested():
        for mutation in mutations:
            rows = mutation.rows
            match mutation.table, mutation.operation:
                case "clients", Operation.UPDATE:
                    resolved = resolve_references(rows, "client_ref", "id", updated.client_ids)
                    _apply_churn(connection, clients, resolved, batch_size, capture)
                case "clients", Operation.INSERT:
                    _insert_with_ids(connection, clients, rows, "client_ref", updated.client_ids, batch_size, capture)
                case "orders", Operation.INSERT:
                    resolved = resolve_references(rows, "client_ref", "client_id", updated.client_ids)
                    _insert_with_ids(connection, orders, resolved, "order_ref", updated.order_ids, batch_size, capture)
                    order_dates = pl.concat([order_dates, rows.select("order_ref", "order_date")])
                case "order_product", Operation.INSERT:
                    resolved = resolve_references(rows, "order_ref", "order_id", updated.order_ids)
                    products = resolved.join(
                        order_dates, on="order_ref", how="left", validate="m:1", maintain_order="left"
                    )
                    missing_dates = products.filter(pl.col("order_date").is_null())
                    if not missing_dates.is_empty():
                        raise ValueError(f"Missing order date for order_ref: {missing_dates['order_ref'][0]}")
                    _insert_rows(connection, tables[mutation.table], products, batch_size, capture)
                case "order_status_history", Operation.INSERT:
                    resolved = resolve_references(rows, "order_ref", "order_id", updated.order_ids)
                    _insert_rows(connection, tables[mutation.table], resolved, batch_size, capture)
                case (("delivery_tracking" | "payments"), (Operation.INSERT | Operation.UPDATE)):
                    resolved = resolve_references(rows, "order_ref", "order_id", updated.order_ids)
                    lifecycle_rows = resolved.drop("order_ref").rename({"order_id": "order_ref"})
                    apply_lifecycle_mutations(
                        connection,
                        schema,
                        (replace(mutation, rows=lifecycle_rows),),
                        batch_size=batch_size,
                        capture=capture,
                    )
                case _:
                    raise ValueError(f"Unsupported store-day mutation: {mutation.table} {mutation.operation}")
    return updated


def _source_tables(schema: str) -> dict[str, Table]:
    """Return SQLAlchemy definitions for non-lifecycle business writes."""
    metadata = MetaData(schema=schema)
    clients = Table(
        "clients",
        metadata,
        Column("id", Integer, Identity(), primary_key=True),
        Column("fullname", String(255), nullable=False),
        Column("preferred_store_id", SmallInteger, nullable=False),
        Column("registration_date", Date, nullable=False),
        Column("churned", Boolean, nullable=False),
        Column("updated_at", Date),
    )
    orders = Table(
        "orders",
        metadata,
        Column("id", Integer, Identity(), primary_key=True),
        Column("client_id", Integer, nullable=False),
        Column("order_date", Date, nullable=False),
        Column("order_source_id", SmallInteger, nullable=False),
        Column("store_id", SmallInteger, nullable=False),
        Column("order_zone_id", SmallInteger),
        Column("preferred_zone_id_at_order", SmallInteger),
        Column("delivery_type_id", SmallInteger, nullable=False),
        Column("total_amount", Numeric(12, 4), nullable=False),
    )
    products = Table(
        "order_product",
        metadata,
        Column("order_id", Integer, primary_key=True),
        Column("product_id", Integer, primary_key=True),
        Column("order_date", Date, nullable=False),
        Column("quantity", Numeric(6, 2), nullable=False),
        Column("sales_price", Numeric(10, 2), nullable=False),
    )
    statuses = Table(
        "order_status_history",
        metadata,
        Column("order_id", Integer, primary_key=True),
        Column("order_status_id", SmallInteger, primary_key=True),
        Column("status_datetime", DateTime, nullable=False),
    )
    return {target.name: target for target in (clients, orders, products, statuses)}


def _insert_with_ids(
    connection: Connection,
    target: Table,
    rows: pl.DataFrame,
    reference_column: str,
    ids_by_reference: dict[int, int],
    batch_size: int,
    capture: RowCapture | None,
) -> None:
    """Insert rows and add their generated IDs to the supplied map.

    Args:
        connection: Connection in the caller's transaction.
        target: Destination table with a generated ID.
        rows: Rows carrying temporary references.
        reference_column: Column that holds those references.
        ids_by_reference: Mutable reference map to extend in place.
        batch_size: Maximum rows per insert batch.
        capture: Optional callback for provisional inserted row images.
    """
    refs = rows[reference_column]
    if refs.null_count() or (refs >= 0).any() or refs.n_unique() != refs.len():
        raise ValueError(f"{target.name} inserts require unique negative {reference_column} values")
    existing = next((ref for ref in refs if ref in ids_by_reference), None)
    if existing is not None:
        raise ValueError(f"{reference_column} already has a database ID: {existing}")

    columns = [
        field.name for field in target.c if field.name != "id" and (not field.nullable or field.name in rows.columns)
    ]
    returned_columns = (target.c.id,) if capture is None else tuple(target.c)
    statement = (
        target.insert()
        .returning(*returned_columns, sort_by_parameter_order=True)
        .execution_options(insertmanyvalues_page_size=batch_size)
    )
    for chunk in rows.iter_slices(batch_size):
        returned = connection.execute(statement, chunk.select(columns).to_dicts()).mappings().all()
        generated = [row["id"] for row in returned]
        if (
            len(generated) != chunk.height
            or len(set(generated)) != chunk.height
            or any(type(value) is not int or value <= 0 for value in generated)
        ):
            raise ValueError(f"Expected one distinct positive ID per {target.name} insert")
        ids_by_reference.update(zip(chunk[reference_column], generated, strict=True))
        if capture is not None:
            capture(WrittenRows(target.name, Operation.INSERT, tuple(dict(row) for row in returned)))


def _insert_rows(
    connection: Connection, target: TableClause, rows: pl.DataFrame, batch_size: int, capture: RowCapture | None
) -> None:
    """Insert a frame in batches and optionally capture database row images.

    Args:
        connection: Connection in the caller's transaction.
        target: Destination business table.
        rows: Rows aligned with the destination columns.
        batch_size: Maximum rows per insert batch.
        capture: Optional callback for provisional inserted row images.
    """
    aligned = rows.select(target.c.keys())
    if capture is None and connection.dialect.name == "postgresql" and connection.dialect.driver == "psycopg":
        # Borrow the transaction's cursor. Only SQLAlchemy owns commit and rollback.
        statement = sql.SQL("COPY {} ({}) FROM STDIN").format(
            sql.Identifier(target.schema, target.name),
            sql.SQL(", ").join(map(sql.Identifier, aligned.columns)),
        )
        with connection.connection.driver_connection.cursor() as cursor, cursor.copy(statement) as stream:
            for row in aligned.iter_rows(buffer_size=batch_size):
                stream.write_row(row)
        return
    for chunk in aligned.iter_slices(batch_size):
        _insert_chunk(connection, target, chunk, capture)


def _insert_chunk(connection: Connection, target: TableClause, chunk: pl.DataFrame, capture: RowCapture | None) -> None:
    """Insert one row batch and optionally capture the returned database rows.

    Args:
        connection: Connection in the caller's transaction.
        target: Destination business table.
        chunk: Rows for one insert batch.
        capture: Optional callback for provisional inserted row images.
    """
    statement = target.insert()
    if capture is None:
        connection.execute(statement, chunk.to_dicts())
        return
    returned = (
        connection.execute(statement.returning(*target.c, sort_by_parameter_order=True), chunk.to_dicts())
        .mappings()
        .all()
    )
    if len(returned) != chunk.height:
        raise ValueError(f"Expected one row image per {target.name} insert")
    capture(WrittenRows(target.name, Operation.INSERT, tuple(dict(row) for row in returned)))


def _apply_churn(
    connection: Connection, clients: Table, rows: pl.DataFrame, batch_size: int, capture: RowCapture | None
) -> None:
    """Mark resolved clients as churned in bounded batches.

    Args:
        connection: Connection in the caller's transaction.
        clients: Destination client table.
        rows: Resolved client IDs and churn fields.
        batch_size: Maximum rows per update batch.
        capture: Optional callback for provisional updated row images.
    """
    if rows["id"].n_unique() != rows.height:
        raise ValueError("Client churn requires unique resolved database IDs")
    for chunk in rows.select("id", "churned", "updated_at").iter_slices(batch_size):
        incoming = (
            values(*(column(name, clients.c[name].type) for name in chunk.columns)).data(chunk.rows()).cte("incoming")
        )
        statement = (
            clients.update()
            .where(clients.c.id == incoming.c.id)
            .values(churned=incoming.c.churned, updated_at=incoming.c.updated_at)
        )
        _execute_update(
            connection,
            clients,
            statement,
            "id",
            chunk["id"],
            capture,
            "Expected exactly one client row per churn update",
        )


def _execute_update(
    connection: Connection,
    target: TableClause,
    statement: Update,
    id_column: str,
    requested: pl.Series,
    capture: RowCapture | None,
    error_message: str,
) -> None:
    """Execute an update and verify that every requested ID was affected.

    Args:
        connection: Connection in the caller's transaction.
        target: Destination business table.
        statement: Update statement to execute.
        id_column: Name of the persisted ID column.
        requested: IDs that must be affected by the update.
        capture: Optional callback for provisional updated row images.
        error_message: Message to use if the database returns unexpected IDs.
    """
    returned_columns = (target.c[id_column],) if capture is None else tuple(target.c)
    returned = connection.execute(statement.returning(*returned_columns)).mappings().all()
    if sorted(row[id_column] for row in returned) != sorted(requested):
        raise ValueError(error_message)
    if capture is not None:
        rows_by_id = {row[id_column]: dict(row) for row in returned}
        capture(WrittenRows(target.name, Operation.UPDATE, tuple(rows_by_id[value] for value in requested)))


def resolve_references(
    rows: pl.DataFrame,
    reference_column: str,
    id_column: str,
    ids_by_reference: dict[int, int],
) -> pl.DataFrame:
    """Add database IDs to an ordered frame of logical references.

    Keep positive references as IDs and use a many-to-one join to resolve
    temporary negative references. Preserve the original reference and row
    order, and raise an error if a row has no valid database ID.

    Args:
        rows: Order-preserving input frame.
        reference_column: Column with positive database IDs or negative
            temporary references.
        id_column: Name of the output database ID column.
        ids_by_reference: Known database IDs keyed by temporary reference.

    Returns:
        Frame containing the resolved ID column in original row order.

    Raises:
        ValueError: An input reference is null, zero, or unresolved.
    """
    if id_column in rows.columns:
        raise ValueError(f"Output ID column already exists: {id_column}")

    lookup = pl.DataFrame(
        {reference_column: list(ids_by_reference), id_column: list(ids_by_reference.values())},
        schema={reference_column: pl.Int64, id_column: pl.Int64},
    )
    reference = pl.col(reference_column)
    database_id = pl.col(id_column)
    resolved = rows.join(lookup, on=reference_column, how="left", validate="m:1", maintain_order="left").with_columns(
        pl.when(reference > 0).then(reference).otherwise(database_id).alias(id_column)
    )
    invalid = resolved.filter(reference.is_null() | (reference == 0) | database_id.is_null() | (database_id <= 0))
    if not invalid.is_empty():
        raise ValueError(f"Invalid or unresolved {reference_column}: {invalid[reference_column][0]!r}")
    return resolved


def apply_lifecycle_mutations(
    connection: Connection,
    schema: str,
    mutations: Iterable[Mutation],
    *,
    batch_size: int = 100,
    capture: RowCapture | None = None,
) -> None:
    """Write ordered tracking and payment changes inside a savepoint.

    Args:
        connection: Connection in the caller's transaction.
        schema: Schema containing the lifecycle tables.
        mutations: Ordered changes with resolved PostgreSQL order IDs.
        batch_size: Maximum rows per SQL statement batch.
        capture: Optional callback for provisional lifecycle row images.
    """
    if not schema:
        raise ValueError("Lifecycle writes require a source schema")
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")

    metadata = MetaData(schema=schema)
    tracking = Table(
        "delivery_tracking",
        metadata,
        Column("order_id", Integer, primary_key=True),
        Column("courier_id", SmallInteger),
        Column("status", String(9)),
        Column("assigned_at", DateTime),
        Column("picked_up_at", DateTime),
        Column("delivered_at", DateTime),
    )
    payments = Table(
        "payments",
        metadata,
        Column("order_id", Integer, primary_key=True),
        Column("amount", Numeric(12, 4)),
        Column("method", String(50)),
        Column("payment_status", String(50)),
        Column("payment_date", Date),
    )
    tables = {tracking.name: tracking, payments.name: payments}
    with connection.begin_nested():
        for mutation in mutations:
            target = tables.get(mutation.table)
            if target is None or mutation.operation not in (Operation.INSERT, Operation.UPDATE):
                raise ValueError("Lifecycle persistence accepts tracking and payment inserts and updates")
            refs = mutation.rows["order_ref"]
            if refs.null_count() or (refs <= 0).any() or refs.n_unique() != refs.len():
                raise ValueError("Lifecycle writes require unique, resolved PostgreSQL order IDs per mutation")

            rows = mutation.rows.rename({"order_ref": "order_id"})
            if mutation.operation == Operation.INSERT:
                _insert_rows(connection, target, rows, batch_size, capture)
            else:
                for batch in rows.iter_slices(batch_size):
                    _update_lifecycle_rows(connection, target, batch, capture)


def _update_lifecycle_rows(
    connection: Connection, target: TableClause, rows: pl.DataFrame, capture: RowCapture | None
) -> None:
    """Apply one guarded lifecycle batch using its expected prior state.

    Args:
        connection: Connection in the caller's transaction.
        target: Tracking or payment table to update.
        rows: Rows with resolved order IDs and the requested next state.
        capture: Optional callback for provisional updated row images.
    """
    if target.name == "delivery_tracking":
        status = rows["status"][0]
        if rows["status"].n_unique() != 1 or status not in (PICKED_UP, DELIVERED):
            raise ValueError("Each tracking update batch must contain a single milestone status")
        previous, timestamp = (ASSIGNED, "picked_up_at") if status == PICKED_UP else (PICKED_UP, "delivered_at")
        if rows[timestamp].null_count():
            raise ValueError(f"Tracking updates require {timestamp}")
        prior_state = target.c.status == previous
        fields = ("status", timestamp)
        keys = ("order_id", "courier_id")
    else:
        prior_state = target.c.payment_status == "unpaid"
        fields = ("payment_status", "payment_date")
        keys = ("order_id",)

    incoming = (
        values(*(column(name, target.c[name].type) for name in (*keys, *fields)))
        .data(rows.select(*keys, *fields).rows())
        .cte("incoming")
    )
    statement = (
        target.update()
        .where(prior_state, *(target.c[key] == incoming.c[key] for key in keys))
        .values({name: incoming.c[name] for name in fields})
    )
    _execute_update(
        connection,
        target,
        statement,
        "order_id",
        rows["order_id"],
        capture,
        f"Expected exactly one current {target.name} row per lifecycle update",
    )
