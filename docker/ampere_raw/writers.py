"""Write typed CDC and JDBC snapshot changes to Raw Iceberg."""

from functools import reduce
from operator import or_

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ampere_raw.config import IcebergConfig
from ampere_raw.contracts import TableSpec
from ampere_raw.models import diff_dictionary_snapshot, latest_dictionary_rows


def raw_events(events: DataFrame, spec: TableSpec) -> DataFrame:
    """Map a projected topic to v8 rows in a single source generation.

    A snapshot identifies one baseline per physical key. Live identifiers
    include Debezium positions so connector redelivery keeps the same ID.
    Kafka preserves order per key while partition routing stays stable.
    """
    key = F.col("business_key")
    image = F.col("row_image")
    snapshot = F.col("_op") == "r"
    position = F.struct("_lsn", "_tx_id", "_tx_order")
    missing_position = F.col("_lsn").isNull() | F.col("_tx_id").isNull() | F.col("_tx_order").isNull()
    identity = F.to_json(F.struct("_op", "business_key", F.when(~snapshot, position).alias("position")))
    # Invalid keys on tombstones must also fail before filtering them out.
    valid = F.when(F.col("_error").isNotNull(), F.raise_error(F.col("_error"))).otherwise(~F.col("_is_tombstone"))
    rows = events.where(valid).select(
        *(
            (key[field.name] if field.name in spec.keys else image[field.name]).alias(field.name)
            for field in spec.fields
        ),
        "_op",
        F.when(~snapshot & missing_position, F.raise_error("missing_position")).otherwise(identity).alias("_event_id"),
        F.format_string("%020d", F.col("offset")).alias("_source_order"),
    )
    # One event can occur twice within the same micro-batch. Keep its first offset.
    return rows.groupBy("_event_id").agg(F.min_by(F.struct("*"), "_source_order").alias("event")).select("event.*")


def month_predicate(rows: DataFrame, spec: TableSpec) -> str:
    """Restrict the target to complete calendar months when replay preserves them."""
    column = spec.month_column
    if not column:
        return ""
    month = F.trunc(F.col(column), "month")
    # Payment settlement can move a key-only snapshot ID to another month.
    if spec.name == "payments":
        month = F.when(F.col("_op") != "r", month)
    # Bound driver metadata and SQL size even on an unordered initial snapshot.
    months = rows.select(month.alias("start")).distinct().limit(25).collect()
    if not months or len(months) > 24 or any(row.start is None for row in months):
        return ""
    field = f"target.`{column}`"
    ranges = []
    for start in sorted(row.start for row in months):
        date = f"DATE '{start.isoformat()}'"
        ranges.append(f"({field} >= {date} AND {field} < add_months({date}, 1))")
    return " AND (" + " OR ".join(ranges) + ")"


def merge_events(events: DataFrame, spec: TableSpec, target: IcebergConfig) -> None:
    """Insert missing events before Spark commits progress, sharing decoded rows across actions."""
    rows = raw_events(events, spec)
    if spec.month_column:
        rows.persist()
    try:
        predicate = month_predicate(rows, spec)
        events.sparkSession.sql(
            f"""MERGE INTO `{target.catalog}`.`{target.namespace}`.`{spec.name}` AS target
                USING {{rows}} AS source ON target._event_id = source._event_id{predicate}
                WHEN NOT MATCHED THEN INSERT *""",
            rows=rows,
        )
    finally:
        if spec.month_column:
            rows.unpersist(blocking=True)


def snapshot_events(current: DataFrame, history: DataFrame, spec: TableSpec, observed_at: str) -> DataFrame:
    """Compare a complete JDBC observation with the latest stored state.

    The caller owns the cached input and serializes writers for this table.
    Empty observations cannot remove a previously populated table.
    """
    key = F.struct(*spec.keys)
    summary = current.agg(
        F.count("*").alias("rows"),
        F.count_distinct(key).alias("keys"),
        F.count(F.when(reduce(or_, (F.col(name).isNull() for name in spec.keys)), 1)).alias("nulls"),
    ).first()
    if summary.rows != summary.keys or summary.nulls:
        raise ValueError(f"Invalid or duplicate physical keys in {spec.name}")
    last = history.agg(F.max("_source_order")).first()[0]
    if last is not None and observed_at <= last:
        raise ValueError(f"Observation time must advance for {spec.name}")
    previous = latest_dictionary_rows(history, spec) if last is not None else None
    if not summary.rows and previous is not None and not previous.isEmpty():
        raise ValueError(f"Unexpected empty snapshot for {spec.name}")
    changes = diff_dictionary_snapshot(current, spec, previous)
    identity = F.struct(F.lit(observed_at).alias("observed_at"), "business_key")
    return changes.select(
        *(
            F.col("business_key" if field.name in spec.keys else "row_image")[field.name].alias(field.name)
            for field in spec.fields
        ),
        "_op",
        F.to_json(identity).alias("_event_id"),
        F.lit(observed_at).alias("_source_order"),
    )


def write_snapshot(current: DataFrame, spec: TableSpec, target: IcebergConfig, observed_at: str) -> None:
    """Append only newly observed changes to a pre-created Iceberg table."""
    table = f"`{target.catalog}`.`{target.namespace}`.`{spec.name}`"
    history = current.sparkSession.table(table)
    events = snapshot_events(current, history, spec, observed_at).persist()
    try:
        if not events.isEmpty():
            events.writeTo(table).append()
    finally:
        events.unpersist()
