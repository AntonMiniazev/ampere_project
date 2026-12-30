"""Track generator requests in a PostgreSQL batch ledger.

The caller writes source mutations and completes the corresponding ledger
records in the same transaction.
"""

from dataclasses import dataclass
from datetime import date, timedelta
from uuid import UUID, uuid4

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Column,
    Date,
    ForeignKey,
    Index,
    Integer,
    MetaData,
    String,
    Table,
    UniqueConstraint,
    Uuid,
    column,
    false,
    inspect,
    select,
    table,
    text,
)
from sqlalchemy.engine import Connection

# Coordinate source progression with the v2 bootstrap transaction lock.
V2_SOURCE_LOCK = 724614902632


def lock_v2_source(connection: Connection) -> None:
    """Acquire the advisory lock for the current PostgreSQL transaction.

    Args:
        connection: Connection in the transaction that owns the lock.
    """
    connection.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": V2_SOURCE_LOCK})


@dataclass(frozen=True, slots=True)
class BatchRecord:
    """A generator request recorded in the PostgreSQL ledger.

    Attributes:
        batch_id: Unique batch identifier.
        dataset_id: Registered dataset containing the batch.
        business_date: Business date written by the request.
        batch_sequence: Monotonic sequence within the dataset.
        status: Ledger status of the request.
        scenario_seed: Effective seed used by the simulation.
        policy_fingerprint: Hash of the effective business policy.
        contract_version: Source contract version used for the writes.
        request_id: Supplemental request identifier, if supplied.
        inflation_evaluated: Whether this batch evaluated the catalog policy.
    """

    batch_id: UUID
    dataset_id: UUID
    business_date: date
    batch_sequence: int
    status: str
    scenario_seed: int
    policy_fingerprint: str
    contract_version: int
    request_id: str | None = None
    inflation_evaluated: bool = False

    def matches_policy(self, seed: int, fingerprint: str, contract_version: int) -> bool:
        """Check whether a request matches the recorded generation inputs.

        Args:
            seed: Requested scenario seed.
            fingerprint: Hash of the requested business policy.
            contract_version: Requested source contract version.

        Returns:
            True when all three values match the committed metadata.
        """
        return (self.scenario_seed, self.policy_fingerprint, self.contract_version) == (
            seed,
            fingerprint,
            contract_version,
        )


class BatchLedger:
    """Metadata and operations for the PostgreSQL generation ledger.

    Attributes:
        source_schema: Schema containing the business tables.
        metadata: SQLAlchemy metadata for the ledger schema.
        datasets: Dataset registration table.
        batches: Generation request table.
    """

    def __init__(self, control_schema: str, source_schema: str) -> None:
        """Bind ledger metadata to the selected PostgreSQL schemas.

        Args:
            control_schema: Schema containing the ledger tables.
            source_schema: Schema containing the business tables.
        """
        if not control_schema or not source_schema:
            raise ValueError("Ledger and source schemas must be specified")
        self.source_schema = source_schema
        self.metadata = MetaData(schema=control_schema)
        self.datasets = Table(
            "datasets",
            self.metadata,
            Column("dataset_id", Uuid, primary_key=True),
            Column("source_schema", String(63), nullable=False, unique=True),
            Column("project_start_date", Date, nullable=False),
        )
        self.batches = Table(
            "batches",
            self.metadata,
            Column("batch_id", Uuid, primary_key=True),
            Column("dataset_id", ForeignKey(self.datasets.c.dataset_id), nullable=False),
            Column("business_date", Date, nullable=False),
            Column("batch_sequence", BigInteger, nullable=False),
            Column("status", String(9), nullable=False),
            Column("scenario_seed", BigInteger, nullable=False),
            Column("policy_fingerprint", String, nullable=False),
            Column("contract_version", Integer, nullable=False),
            Column("request_id", String),
            Column("inflation_evaluated", Boolean, nullable=False, server_default=false()),
            UniqueConstraint("dataset_id", "request_id"),
            UniqueConstraint("dataset_id", "batch_sequence"),
            CheckConstraint("status IN ('started', 'completed')"),
        )
        Index(
            "uq_v2_scheduled_date",
            self.batches.c.dataset_id,
            self.batches.c.business_date,
            unique=True,
            postgresql_where=self.batches.c.request_id.is_(None),
        )
        self._batch_columns = tuple(self.batches.c)

    def upgrade_inflation_marker(self, connection: Connection) -> None:
        """Move recorded inflation evaluations onto batches and remove the old table.

        Args:
            connection: Connection in the transaction holding the source lock.

        Raises:
            ValueError: The old table name belongs to an unexpected table.
        """
        schema = self.batches.schema
        inspector = inspect(connection)
        if not inspector.has_table("batch_table_counts", schema=schema):
            return
        foreign_keys = inspector.get_foreign_keys(
            "batch_table_counts", schema=schema, postgresql_ignore_search_path=True
        )
        if not any(
            key["constrained_columns"] == ["batch_id"]
            and key["referred_schema"] == schema
            and key["referred_table"] == self.batches.name
            and key["referred_columns"] == ["batch_id"]
            for key in foreign_keys
        ):
            raise ValueError("Cannot migrate batch_table_counts without its v2 batches foreign key")

        preparer = connection.dialect.identifier_preparer
        batches = preparer.format_table(self.batches)
        counts = f"{preparer.quote_schema(schema)}.batch_table_counts"
        connection.exec_driver_sql(
            f"ALTER TABLE {batches} ADD COLUMN IF NOT EXISTS inflation_evaluated boolean NOT NULL DEFAULT false"
        )
        connection.exec_driver_sql(
            f"""
            UPDATE {batches} AS batch
            SET inflation_evaluated = true
            WHERE batch.status = 'completed' AND EXISTS (
                SELECT 1 FROM {counts} AS counts
                WHERE counts.batch_id = batch.batch_id AND counts.source_table = 'products'
            )
            """
        )
        connection.exec_driver_sql(f"DROP TABLE {counts} RESTRICT")

    def find_dataset_start(self, connection: Connection, dataset_id: UUID) -> date | None:
        """Read the registered start date if the source has a ledger entry.

        Args:
            connection: Connection in the caller's locked transaction.
            dataset_id: Dataset identifier to check.

        Returns:
            First business date, or None if the schema has no registration.

        Raises:
            ValueError: The selected schema or dataset ID is registered to
                a different target.
        """
        if not inspect(connection).has_table(self.datasets.name, schema=self.datasets.schema):
            return None
        registrations = connection.execute(
            select(
                self.datasets.c.dataset_id,
                self.datasets.c.source_schema,
                self.datasets.c.project_start_date,
            ).where((self.datasets.c.source_schema == self.source_schema) | (self.datasets.c.dataset_id == dataset_id))
        ).all()
        if not registrations:
            return None
        registration = registrations[0]
        if (
            len(registrations) != 1
            or registration.dataset_id != dataset_id
            or registration.source_schema != self.source_schema
        ):
            raise ValueError("V2 dataset does not match the selected PostgreSQL source schema")
        return registration.project_start_date

    def ensure_dataset(self, connection: Connection, dataset_id: UUID, start_date: date) -> date:
        """Register an empty bootstrapped source in the first write transaction.

        Args:
            connection: Connection in the caller's locked write transaction.
            dataset_id: Dataset identifier to use for a fresh source.
            start_date: First business date of the requested generation.

        Returns:
            The existing registered date or the date registered by this call.

        Raises:
            ValueError: Bootstrap is missing, the source has unregistered
                orders, or its registered dataset conflicts with the request.
        """
        registered_start = self.find_dataset_start(connection, dataset_id)
        if registered_start is not None:
            return registered_start

        orders = table("orders", column("id"), schema=self.source_schema)
        if not inspect(connection).has_table(orders.name, schema=orders.schema):
            raise ValueError("Run Ampere bootstrap v2 for the selected PostgreSQL schema before generating orders")
        if connection.scalar(select(select(orders.c.id).exists())):
            raise ValueError("Cannot initialize the generator ledger for a source that already contains orders")

        self.metadata.create_all(connection)
        connection.execute(
            self.datasets.insert().values(
                dataset_id=dataset_id,
                source_schema=self.source_schema,
                project_start_date=start_date,
            )
        )
        return start_date

    def find(
        self, connection: Connection, dataset_id: UUID, day: date, request_id: str | None = None
    ) -> BatchRecord | None:
        """Look up a canonical or supplemental batch.

        Args:
            connection: Connection used to query the ledger.
            dataset_id: Dataset whose batches are searched.
            day: Business date of a canonical request.
            request_id: Supplemental request ID, if looking up a named request.

        Returns:
            Matching record or None if the ledger contains no matching request.
        """
        identity = (
            (self.batches.c.business_date == day) & self.batches.c.request_id.is_(None)
            if request_id is None
            else self.batches.c.request_id == request_id
        )
        row = (
            connection.execute(select(*self._batch_columns).where(self.batches.c.dataset_id == dataset_id, identity))
            .mappings()
            .one_or_none()
        )
        return None if row is None else BatchRecord(**row)

    def latest_completed(
        self, connection: Connection, dataset_id: UUID, *, canonical_only: bool = False
    ) -> BatchRecord | None:
        """Read the dataset's highest-sequence completed batch.

        Args:
            connection: Connection used to query the ledger.
            dataset_id: Dataset whose batches are searched.
            canonical_only: Whether to exclude supplemental requests.

        Returns:
            Latest matching record, or None if there is no completed batch.
        """
        statement = select(*self._batch_columns).where(
            self.batches.c.dataset_id == dataset_id, self.batches.c.status == "completed"
        )
        if canonical_only:
            statement = statement.where(self.batches.c.request_id.is_(None))
        row = (
            connection.execute(statement.order_by(self.batches.c.batch_sequence.desc()).limit(1))
            .mappings()
            .one_or_none()
        )
        return None if row is None else BatchRecord(**row)

    def completed_between(
        self, connection: Connection, dataset_id: UUID, start: date, end: date
    ) -> tuple[BatchRecord, ...]:
        """Read committed batches within an inclusive business-date range.

        Args:
            connection: Connection used to query the ledger.
            dataset_id: Dataset whose batches are searched.
            start: First business date to include.
            end: Last business date to include.

        Returns:
            Canonical and supplemental records in batch sequence order.
        """
        statement = (
            select(*self._batch_columns)
            .where(
                self.batches.c.dataset_id == dataset_id,
                self.batches.c.status == "completed",
                self.batches.c.business_date.between(start, end),
            )
            .order_by(self.batches.c.batch_sequence)
        )
        return tuple(BatchRecord(**row) for row in connection.execute(statement).mappings())

    def has_catalog_revision(self, connection: Connection, dataset_id: UUID, day: date) -> bool:
        """Check whether a completed request evaluated inflation on this date.

        Args:
            connection: Connection in the caller's locked transaction.
            dataset_id: Dataset to check for a catalog revision.
            day: Business date of the potential revision.

        Returns:
            True if the policy was evaluated, including when no amounts changed.
        """
        revisions = select(self.batches.c.batch_id).where(
            self.batches.c.dataset_id == dataset_id,
            self.batches.c.business_date == day,
            self.batches.c.status == "completed",
            self.batches.c.inflation_evaluated,
        )
        return bool(connection.scalar(select(revisions.exists())))

    def start(
        self,
        connection: Connection,
        dataset_id: UUID,
        day: date,
        first_date: date,
        prior: BatchRecord | None,
        seed: int,
        policy_fingerprint: str,
        contract_version: int,
        request_id: str | None = None,
        batch_id: UUID | None = None,
    ) -> BatchRecord:
        """Start a request at the next valid ledger position.

        Args:
            connection: Connection in the caller's locked transaction.
            dataset_id: Registered dataset to generate.
            day: Business date of the requested batch.
            first_date: First business date of the registered dataset.
            prior: Most recent completed batch, if any.
            seed: Effective scenario seed used for generation.
            policy_fingerprint: Hash of the business policy.
            contract_version: Source contract version to record.
            request_id: Optional identifier for a supplemental daily request.
            batch_id: Stable identity when a manual run starts the business date.

        Returns:
            New ledger record with started status.

        Raises:
            ValueError: The requested date would skip the next canonical date or
                cannot accept a supplemental request.
        """
        expected_day = first_date if prior is None else prior.business_date + timedelta(days=1)
        if request_id is not None:
            if prior is None or day != prior.business_date:
                raise ValueError("A supplemental request requires the latest completed business date")
        elif day != expected_day:
            raise ValueError(f"Expected next business date {expected_day}, received {day}")
        sequence = 1 if prior is None else prior.batch_sequence + 1
        row = (
            connection.execute(
                self.batches.insert()
                .values(
                    batch_id=batch_id or uuid4(),
                    dataset_id=dataset_id,
                    business_date=day,
                    batch_sequence=sequence,
                    status="started",
                    scenario_seed=seed,
                    policy_fingerprint=policy_fingerprint,
                    contract_version=contract_version,
                    request_id=request_id,
                )
                .returning(*self._batch_columns)
            )
            .mappings()
            .one()
        )
        return BatchRecord(**row)

    def complete(
        self,
        connection: Connection,
        batch: BatchRecord,
        *,
        inflation_evaluated: bool,
    ) -> BatchRecord:
        """Complete a started batch and record whether it evaluated inflation.

        Args:
            connection: Connection in the transaction containing the business
                writes.
            batch: Started ledger record to complete.
            inflation_evaluated: Whether this batch applied the catalog policy.

        Returns:
            Completed batch record.

        Raises:
            RuntimeError: The ledger row is no longer in the started state.
        """
        row = (
            connection.execute(
                self.batches.update()
                .where(self.batches.c.batch_id == batch.batch_id, self.batches.c.status == "started")
                .values(status="completed", inflation_evaluated=inflation_evaluated)
                .returning(*self._batch_columns)
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            raise RuntimeError(f"Could not complete v2 batch {batch.batch_id}")
        return BatchRecord(**row)
