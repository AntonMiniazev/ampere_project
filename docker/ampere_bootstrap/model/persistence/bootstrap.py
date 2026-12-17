"""Provision and seed the PostgreSQL tables for generator v2.

Bootstrap and generator use the same transaction lock to serialize changes to
the source.
"""

from collections.abc import Callable

from sqlalchemy import column, inspect, select, table, text
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.schema import CreateSchema

from ampere_bootstrap.config import BootstrapPolicy
from ampere_bootstrap.domain.seed import BootstrapConflict, BootstrapResult
from ampere_bootstrap.persistence.schema import build_schema
from ampere_bootstrap.seed.catalog import load_catalog
from ampere_bootstrap.seed.population import build_seed_rows

BOOTSTRAP_LOCK = 724614902632
INSERT_BATCH_SIZE = 1000


class PostgresBootstrap:
    """Transactional provisioner for the v2 source tables.

    Attributes:
        engine: SQLAlchemy engine for the target PostgreSQL database.
    """

    def __init__(self, engine: Engine):
        """Bind the provisioner to a PostgreSQL engine.

        Args:
            engine: Engine for the database to provision.
        """
        if engine.dialect.name != "postgresql":
            raise ValueError("Ampere bootstrap requires PostgreSQL")
        self.engine = engine

    def run(
        self,
        schema: str,
        policy: BootstrapPolicy,
        *,
        reset: bool = False,
        after_seed: Callable[[Connection, str], None] | None = None,
    ) -> BootstrapResult:
        """Create or reset the v2 business tables in one transaction.

        A reset also removes the generator's recorded progress for this source.

        Args:
            schema: Destination PostgreSQL schema.
            policy: Policy that determines which rows to seed.
            reset: Whether to replace existing Ampere tables.
            after_seed: Optional callback that receives the transaction connection
            and schema after seeding. If it raises, the transaction rolls back.

        Returns:
            Provisioning outcome identifying the schema and whether rows were
            seeded.

        Raises:
            BootstrapConflict: Only part of the expected source exists and reset
                is disabled.
            SQLAlchemyError: PostgreSQL rejects the operation, for example when
                a reset would break external dependencies.
        """
        if not schema.strip():
            raise ValueError("Bootstrap requires a source schema")
        metadata = build_schema(schema)
        source_tables = {table.name for table in metadata.tables.values()}

        with self.engine.begin() as connection:
            connection.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": BOOTSTRAP_LOCK})
            inspector = inspect(connection)
            if inspector.has_schema(schema):
                schema_tables = set(inspector.get_table_names(schema=schema))
                existing = source_tables.intersection(schema_tables)
                if existing and not reset:
                    if existing != source_tables:
                        raise BootstrapConflict(
                            f"Schema {schema} contains some Ampere tables. Use --reset to replace them."
                        )
                    return BootstrapResult(schema, created=False)
                if existing:
                    preparer = connection.dialect.identifier_preparer
                    names = [preparer.format_table(table) for table in metadata.sorted_tables if table.name in existing]
                    connection.exec_driver_sql(f"DROP TABLE {', '.join(names)} RESTRICT")
                if reset and "datasets" in schema_tables:
                    _clear_generation_ledger(connection, schema, schema_tables)
            else:
                connection.execute(CreateSchema(schema))

            rows = build_seed_rows(policy, load_catalog())
            metadata.create_all(connection, checkfirst=False)
            for table in metadata.sorted_tables:
                seed = rows.get(table.name, [])
                for start in range(0, len(seed), INSERT_BATCH_SIZE):
                    connection.execute(table.insert(), seed[start : start + INSERT_BATCH_SIZE])
            if after_seed is not None:
                after_seed(connection, schema)
        return BootstrapResult(schema, created=True)


def _clear_generation_ledger(connection: Connection, schema: str, schema_tables: set[str]) -> None:
    """Remove the selected source's generator records inside its reset transaction.

    The v2 ledger lives alongside the business tables. Check its columns
    before using its generic table names and keep registrations for other
    sources intact.

    Args:
        connection: Connection holding the source reset transaction lock.
        schema: Source schema being reset.
        schema_tables: Table names present when the reset started.
    """
    inspector = inspect(connection)
    datasets = table(
        "datasets", column("dataset_id"), column("source_schema"), column("project_start_date"), schema=schema
    )
    batches = table("batches", column("batch_id"), column("dataset_id"), column("policy_fingerprint"), schema=schema)
    counts = table(
        "batch_table_counts", column("batch_id"), column("source_table"), column("change_count"), schema=schema
    )
    for ledger_table in (datasets, batches):
        if ledger_table.name not in schema_tables or not set(ledger_table.c.keys()).issubset(
            col["name"] for col in inspector.get_columns(ledger_table.name, schema=schema)
        ):
            return

    source = datasets.c.source_schema == schema
    dataset_ids = select(datasets.c.dataset_id).where(source)
    source_batches = batches.c.dataset_id.in_(dataset_ids)
    # A reset can run before the generator upgrades an existing ledger.
    if counts.name in schema_tables and set(counts.c.keys()).issubset(
        col["name"] for col in inspector.get_columns(counts.name, schema=schema)
    ):
        batch_ids = select(batches.c.batch_id).where(source_batches)
        connection.execute(counts.delete().where(counts.c.batch_id.in_(batch_ids)))
    connection.execute(batches.delete().where(source_batches))
    connection.execute(datasets.delete().where(source))
