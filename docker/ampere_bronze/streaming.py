"""Consume Raw appends from published Iceberg boundaries."""

from functools import partial

from pyspark.sql import DataFrame, SparkSession

from ampere_bronze.iceberg import Table, current_version, latest_events, merge_table, validate_events, validate_winners
from tools.contracts.spark_conformance import _active_metadata


def append_boundary(metadata: dict, previous: int | None, head: int) -> int | None:
    """Find an exclusive timestamp that starts at the first unpublished commit."""
    snapshots = {snapshot["snapshot-id"]: snapshot for snapshot in metadata["snapshots"]}
    cursor = head
    last_timestamp = None
    repeated_timestamp = None
    while cursor != previous:
        snapshot = snapshots.get(cursor)
        if snapshot is None:
            raise RuntimeError("Raw snapshot ancestry is unavailable. Rebuild Bronze.")
        if snapshot["summary"]["operation"] not in {"append", "replace"}:
            raise RuntimeError("Raw contains a non-append data change. Rebuild Bronze.")
        timestamp = snapshot["timestamp-ms"]
        if last_timestamp is not None and timestamp < last_timestamp:
            raise RuntimeError("Raw snapshot timestamps regressed")
        if timestamp != last_timestamp:
            repeated_timestamp = None
        else:
            repeated_timestamp = timestamp
        last_timestamp = timestamp
        cursor = snapshot.get("parent-snapshot-id")
    if previous is None:
        return None
    if previous not in snapshots or last_timestamp is None or snapshots[previous]["timestamp-ms"] >= last_timestamp:
        raise RuntimeError("Cannot seed an unambiguous checkpoint from the prior Raw snapshot")
    boundary = snapshots[previous]["timestamp-ms"] + 1
    if boundary == repeated_timestamp:
        raise RuntimeError("Several Raw snapshots share the checkpoint start timestamp")
    return boundary


def process_batch(events: DataFrame, batch_id: int, *, table: Table) -> None:
    """Apply the winning image for each physical key, including deletes."""
    events.persist()
    try:
        validate_events(events, table)
        winners = latest_events(events, table).persist()
        try:
            validate_winners(winners, table)
            merge_table(events.sparkSession, winners, table)
        finally:
            winners.unpersist()
    finally:
        events.unpersist()


def stream_table(spark: SparkSession, table: Table, source: dict, before: dict, root: str) -> str | None:
    spark.catalog.refreshTable(table.source)
    metadata = _active_metadata(spark, table.source)
    head = metadata.get("current-snapshot-id")
    head = None if head in (None, -1) else head
    if metadata["table-uuid"] != before["raw_uuid"]:
        raise RuntimeError(f"{table.source} was recreated. Rebuild Bronze.")
    if (metadata["table-uuid"], head) != (source["uuid"], source["snapshot_id"]):
        raise RuntimeError(f"Raw head for {table.name} differs from the publication")

    checkpoint = before.get("checkpoint")
    path = spark._jvm.org.apache.hadoop.fs.Path
    hadoop = spark.sparkContext._jsc.hadoopConfiguration()
    if checkpoint:
        marker = path(f"{checkpoint}/metadata")
        if not marker.getFileSystem(hadoop).exists(marker):
            raise RuntimeError(f"Missing committed stream checkpoint for {table.name}")
    previous = before["raw_snapshot_id"]
    if head == previous:
        return checkpoint
    if head is None:
        raise RuntimeError(f"Raw head disappeared for {table.name}")

    start = append_boundary(metadata, previous, head)
    events = spark.readStream.format("iceberg")
    if checkpoint is None and start is not None:
        events = events.option("stream-from-timestamp", start)
    checkpoint = checkpoint or f"{root}/{table.name}"
    query = (
        events.load(table.source)
        .writeStream.queryName(f"bronze_{table.name}")
        .option("checkpointLocation", checkpoint)
        .foreachBatch(partial(process_batch, table=table))
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    spark.catalog.refreshTable(table.source)
    if current_version(spark, table.source) != source:
        raise RuntimeError(f"Raw changed during streaming for {table.name}. Rebuild Bronze.")
    return checkpoint
