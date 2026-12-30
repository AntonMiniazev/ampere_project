"""Read pinned Iceberg versions and apply bounded, idempotent Bronze writes."""

from dataclasses import dataclass
from typing import Any

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from tools.contracts.ampere_contract import ResolvedTable
from tools.contracts.spark_conformance import _active_metadata, quote_identifier, spark_type

RAW_CATALOG = "iceberg_ampere_raw"
BRONZE_CATALOG = "iceberg_ampere_bronze"

# These five tables share order relationships and run after the eleven lookups.
FACT_TABLES = frozenset({"orders", "order_product", "order_status_history", "payments", "delivery_tracking"})


@dataclass(frozen=True)
class Table:
    """A physical source key and its contracted Bronze target."""

    raw: ResolvedTable
    bronze: ResolvedTable

    @property
    def name(self) -> str:
        return self.raw.name

    @property
    def keys(self) -> tuple[str, ...]:
        assert self.raw.ingestion is not None
        return tuple(self.raw.ingestion["entity_keys"])

    @property
    def columns(self) -> tuple[str, ...]:
        return self.bronze.column_names

    @property
    def source(self) -> str:
        return identifier(RAW_CATALOG, self.raw)

    @property
    def target(self) -> str:
        return identifier(BRONZE_CATALOG, self.bronze)


def identifier(catalog: str, table: ResolvedTable) -> str:
    """Format a contract-resolved, fully qualified Spark table identifier."""
    return ".".join(quote_identifier(part) for part in (catalog, table.namespace, table.name))


def current_version(spark: SparkSession, target: str) -> dict[str, Any]:
    """Read the current snapshot and table identity from one metadata object."""
    metadata = _active_metadata(spark, target)
    uuid = metadata["table-uuid"]
    snapshot_id = metadata.get("current-snapshot-id")
    if not isinstance(uuid, str) or not uuid:
        raise ValueError(f"Missing Iceberg table UUID for {target}")
    return {"uuid": uuid, "snapshot_id": None if snapshot_id in (None, -1) else int(snapshot_id)}


def read_version(
    spark: SparkSession, target: str, version: dict[str, Any], *, current: dict[str, Any] | None = None
) -> DataFrame:
    """Read exactly the recorded version and reject an intervening table recreation."""
    observed = current if current is not None else current_version(spark, target)
    if observed["uuid"] != version["uuid"]:
        raise RuntimeError(f"{target} was recreated. Start a full rebuild.")
    if version["snapshot_id"] is None:
        # Iceberg has no snapshot when the initialized table is still empty.
        return spark.table(target).limit(0)
    return spark.sql(f"SELECT * FROM {target} VERSION AS OF {int(version['snapshot_id'])}")


def validate_target(spark: SparkSession, table: Table) -> None:
    """Reject schema drift before touching a target table."""
    actual = tuple(
        (field.name, spark_type(field.dataType.simpleString())) for field in spark.table(table.target).schema
    )
    expected = tuple((column["name"], spark_type(column["type_text"])) for column in table.bronze.columns)
    if actual != expected:
        raise ValueError(f"Unexpected schema for {table.target}: expected {expected}, found {actual}")


def latest_events(events: DataFrame, table: Table) -> DataFrame:
    """Select winning images by physical key, including pending tombstones.

    A repeated Raw event keeps its earliest occurrence. A single topic offset
    per key or JDBC observation time is the authority for event order.
    """
    keys = table.keys
    # Raw normally produces one copy of an event. Keep the oldest occurrence
    # if it is present twice. Conflicting copies at that position stay visible
    # here so key validation can reject them when they win.
    by_event = Window.partitionBy(*keys, "_event_id")
    first = (
        events.withColumn("_first_order", F.min("_source_order").over(by_event))
        .where(F.col("_first_order") == F.col("_source_order"))
        .drop("_first_order")
    )
    by_key = Window.partitionBy(*keys)
    return (
        first.withColumn("_last_order", F.max("_source_order").over(by_key))
        .where(F.col("_last_order") == F.col("_source_order"))
        .select(*table.columns, "_op", "_event_id")
        .dropDuplicates()
    )


def validate_events(events: DataFrame, table: Table) -> None:
    """Reject invalid event fields and incomplete live images before staging."""
    invalid = (
        F.col("_event_id").isNull()
        | F.col("_source_order").isNull()
        | F.col("_op").isNull()
        | ~F.col("_op").isin("r", "c", "u", "d")
    )
    for key in table.keys:
        invalid |= F.col(key).isNull()
    for column in table.raw.columns:
        if column.get("source_nullable") is False and column["name"] not in table.keys:
            invalid |= (F.col("_op") != "d") & F.col(column["name"]).isNull()
    if events.where(invalid).limit(1).count():
        raise ValueError(f"Invalid key or Raw event fields in {table.source}")


def validate_winners(winners: DataFrame, table: Table) -> None:
    """Fail before writes when two distinct images share the winning order."""
    if winners.groupBy(*table.keys).count().where("count > 1").limit(1).count():
        raise ValueError(f"Conflicting winning Raw events for {table.source}")


def stage_changes(
    spark: SparkSession,
    winners: DataFrame,
    table: Table,
    before: dict[str, Any],
    path: str,
) -> None:
    """Persist changed keys and both row images before touching Bronze."""
    affected = winners.select(*table.keys)
    old = (
        read_version(spark, table.target, before)
        .join(affected, list(table.keys), "inner")
        .select(*table.columns, F.lit("old").alias("_side"))
    )
    new = winners.where(F.col("_op") != "d").select(*table.columns, F.lit("new").alias("_side"))
    old.unionByName(new).write.mode("overwrite").parquet(path)


def replace_table(staged: DataFrame, table: Table) -> None:
    """Atomically replace the initialized table while retaining its layout."""
    staged.where(F.col("_op") != "d").select(*table.columns).writeTo(table.target).overwrite(F.lit(True))


def month_predicate(images: DataFrame, table: Table) -> str:
    """Restrict target scans to months represented by old and new row images."""
    spec = table.bronze.partition_spec
    if len(spec) != 1 or spec[0]["transform"] != "months":
        return ""
    column = spec[0]["source"]
    months = images.select(F.trunc(F.col(column), "month").alias("start")).distinct().limit(25).collect()
    if not months or len(months) > 24:
        return ""
    field = f"target.{quote_identifier(column)}"
    ranges = []
    for row in months:
        if row.start is None:
            ranges.append(f"{field} IS NULL")
        else:
            start = f"DATE '{row.start.isoformat()}'"
            ranges.append(f"({field} >= {start} AND {field} < add_months({start}, 1))")
    return " AND (" + " OR ".join(sorted(ranges)) + ")"


def merge_table(spark: SparkSession, staged: DataFrame, table: Table, changes: DataFrame | None) -> None:
    """Apply a staged daily increment by physical key, including deletes."""
    condition = " AND ".join(f"target.{key} = source.{key}" for key in map(quote_identifier, table.keys))
    if changes is not None:
        condition += month_predicate(changes, table)
    assignment = ", ".join(f"target.{col} = source.{col}" for col in map(quote_identifier, table.columns))
    names = ", ".join(map(quote_identifier, table.columns))
    values = ", ".join(f"source.{col}" for col in map(quote_identifier, table.columns))
    spark.sql(
        f"""
        MERGE INTO {table.target} AS target
        USING {{rows}} AS source ON {condition}
        WHEN MATCHED AND source._op = 'd' THEN DELETE
        WHEN MATCHED THEN UPDATE SET {assignment}
        WHEN NOT MATCHED AND source._op <> 'd' THEN INSERT ({names}) VALUES ({values})
        """,
        rows=staged,
    )
