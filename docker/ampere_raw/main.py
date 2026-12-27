"""Drain Kafka and then observe each PostgreSQL dictionary in the same Spark job."""

import json
import logging
import os
import re
from argparse import ArgumentParser
from datetime import UTC, date, datetime
from pathlib import Path
from time import monotonic
from urllib.parse import urlsplit

from pyspark.sql import DataFrame, SparkSession

from ampere_raw.config import RawConfig, load_config
from ampere_raw.contracts import TableSpec, build_specs
from ampere_raw.models import decode_batch
from ampere_raw.readers import (
    KafkaReader,
    RegistryClient,
    dictionary_specs,
    input_clients,
    postgres_options,
    read_snapshot,
)
from ampere_raw.writers import merge_events, write_snapshot
from tools.contracts.ampere_contract import load_contract
from tools.contracts.spark_conformance import _active_metadata

logger = logging.getLogger("ampere_raw")


def run_stream(
    reader: KafkaReader,
    registry: RegistryClient,
    config: RawConfig,
    checkpoint: str,
) -> None:
    """Drain available records and propagate any sink failure to the driver."""
    location = urlsplit(checkpoint)
    if (
        location.scheme != "s3a"
        or not location.hostname
        or not location.path.strip("/")
        or location.username
        or location.query
        or location.fragment
    ):
        raise ValueError("Supply a dedicated s3a://bucket/checkpoint-prefix on MinIO")

    specs = build_specs(load_contract())
    for spec in specs.values():
        if spec.kind == "wal_cdc":
            topic = config.source_prefix + spec.name
            run_topic(reader, registry, config, checkpoint.rstrip("/"), topic, spec)


def run_topic(
    reader: KafkaReader, registry: RegistryClient, config: RawConfig, checkpoint: str, topic: str, spec: TableSpec
) -> None:
    """Finish one topic before opening the next query on the same SparkSession."""
    location, offsets = merge_checkpoint(reader.spark, checkpoint, spec.name, topic)
    topics = {topic: spec}
    started = monotonic()
    batches = 0
    logger.info("CDC start table=%s", spec.name)

    def write_batch(batch: DataFrame, batch_id: int) -> None:
        """Resolve writer schemas and commit this table before advancing its checkpoint."""
        nonlocal batches
        batch_started = monotonic()
        # The schema scan and merge share one Kafka read.
        batch.persist()
        try:
            for table_spec, events in decode_batch(batch, registry, topics, max_schema_ids=config.registry.max_schema_ids):
                merge_events(events, table_spec, config.iceberg)
            batches += 1
        finally:
            batch.unpersist(blocking=True)
        # Spark records checkpoint progress after this callback returns.
        logger.info(
            "CDC batch written table=%s batch_id=%d batches_this_run=%d seconds=%.1f",
            spec.name, batch_id, batches, monotonic() - batch_started,
        )

    query = (
        reader.stream([topic], config, starting_offsets=offsets)
        .writeStream.queryName(f"{config.streaming.query_name}_{spec.name}")
        .option("checkpointLocation", location)
        .trigger(availableNow=True)
        .foreachBatch(write_batch)
        .start()
    )
    query.awaitTermination()
    logger.info("CDC complete table=%s batches=%d seconds=%.1f", spec.name, batches, monotonic() - started)


def merge_checkpoint(spark: SparkSession, root: str, name: str, topic: str) -> tuple[str, str | None]:
    """Resume the original MERGE query or seed a new one from committed append progress."""
    jvm = spark._jvm
    hadoop = spark.sparkContext._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path
    fs = path(root).getFileSystem(hadoop)
    merge = f"{root}/merge/{name}"
    if fs.exists(path(f"{merge}/sources/0/0")):
        return merge, None

    native = f"{root}/native/{name}"
    commits = path(f"{native}/commits")
    if not fs.exists(commits):
        return f"{root}/{name}", None
    batches = (status.getPath().getName() for status in fs.listStatus(commits))
    committed = max((int(batch) for batch in batches if batch.isascii() and batch.isdecimal()), default=None)
    if committed is None:
        return f"{root}/{name}", None

    # An uncommitted append batch can replay through MERGE using the stable event ID.
    reader = jvm.java.io.BufferedReader(
        jvm.java.io.InputStreamReader(fs.open(path(f"{native}/offsets/{committed}")), "UTF-8")
    )
    try:
        if reader.readLine() != "v1":
            raise ValueError(f"Unsupported Spark offset log version for {topic}")
        reader.readLine()  # Batch metadata precedes the single Kafka source offset.
        offsets = json.loads(reader.readLine())
        partitions = offsets.get(topic, {})
        if reader.readLine() is not None or set(offsets) != {topic} or not partitions or any(
            not part.isascii() or not part.isdecimal() or type(offset) is not int or offset < 0
            for part, offset in partitions.items()
        ):
            raise ValueError(f"Unexpected Kafka offsets in checkpoint for {topic}")
        return merge, json.dumps(offsets)
    finally:
        reader.close()


def publish_boundary(spark: SparkSession, config: RawConfig, checkpoint: str, publication_id: str) -> None:
    """Seal daily inputs under the reset-owned prefix before releasing the Airflow pool."""
    root = "s3a://ampere-raw/checkpoints/ampere_raw"
    if checkpoint.rstrip("/") != f"{root}/tables" or not re.fullmatch(r"[0-9a-f]{64}", publication_id):
        raise ValueError("Invalid daily publication location or ID")
    path = spark._jvm.org.apache.hadoop.fs.Path(f"{root}/publications/{publication_id}.json")
    fs = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if fs.exists(path):
        # The previous attempt may have succeeded before Airflow lost the driver.
        return
    versions = {}
    for spec in load_contract().layer_tables("ampere_raw"):
        target = f"{config.iceberg.catalog}.{config.iceberg.namespace}.{spec.name}"
        metadata = _active_metadata(spark, target)
        snapshot = metadata.get("current-snapshot-id")
        versions[spec.name] = {
            "uuid": metadata["table-uuid"],
            "snapshot_id": None if snapshot == -1 else snapshot,
        }
    body = json.dumps(versions, sort_keys=True).encode("utf-8")
    stream = fs.create(path, False)
    try:
        stream.write(bytearray(body))
    finally:
        stream.close()


def require_cdc_ready(spark: SparkSession, config: RawConfig, env: dict[str, str]) -> None:
    """Check the committed day's sample without counting or joining all CDC topics."""
    day = date.fromisoformat(env["AMPERE_RAW_SAMPLE_ORDER_DATE"])
    sample = env["AMPERE_RAW_SAMPLE_ORDER_ID"]
    if sample == "":
        logger.info("Committed generation had no orders on %s", day)
        return
    order_id = int(sample)
    if order_id <= 0:
        raise ValueError("Invalid generated order ID")
    target = config.iceberg
    orders = spark.table(f"{target.catalog}.{target.namespace}.orders")
    match = orders.where((orders.id == order_id) & (orders.order_date == day) & (orders._op != "d"))
    if match.isEmpty():
        raise RuntimeError(f"Daily CDC sample missing for {day}. Retry Raw from its checkpoints.")
    logger.info("Daily CDC sample present for %s", day)


def run_snapshots(spark: SparkSession, config: RawConfig, options: dict[str, str]) -> None:
    """Read and publish one table at a time, even when the CDC stream was quiet."""
    for spec in dictionary_specs(build_specs(load_contract())).values():
        started = monotonic()
        observed_at = datetime.now(UTC).isoformat(timespec="microseconds")
        current = read_snapshot(spark, spec, config.postgresql, options).persist()
        try:
            write_snapshot(current, spec, config.iceberg, observed_at)
        finally:
            current.unpersist()
        logger.info("JDBC complete table=%s seconds=%.1f", spec.name, monotonic() - started)


def main() -> None:
    """Run the Raw application with credentials injected by the SparkApplication."""
    parser = ArgumentParser()
    # Accept the profile argument from templates deployed before consolidation.
    parser.add_argument("--profile", choices=("backfill", "daily"))
    parser.add_argument("--config", type=Path)
    parser.add_argument("--checkpoint", required=True)
    parser.add_argument("--require-cdc-ready", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logger.setLevel(logging.INFO)
    config = load_config(args.config)
    logger.info(
        "Raw start max_offsets=%d records_per_partition=%d",
        config.kafka.max_offsets_per_trigger, config.kafka.max_records_per_partition,
    )
    spark = (
        SparkSession.builder.appName(config.spark.app_name)
        .config("spark.sql.session.timeZone", config.spark.timezone)
        .getOrCreate()
    )
    try:
        # v1.2.18 keeps code generation off in the shared template for the append projection.
        spark.conf.set("spark.sql.codegen.wholeStage", "true")
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        spark.sparkContext.setLogLevel("WARN")
        spark.conf.set(
            f"spark.sql.catalog.{config.iceberg.catalog}.credential",
            os.environ["LAKEKEEPER_CLIENT_ID"] + ":" + os.environ["LAKEKEEPER_CLIENT_SECRET"],
        )
        if args.checkpoint.rstrip("/") == "s3a://ampere-raw/checkpoints/ampere_raw/tables":
            marker = spark._jvm.org.apache.hadoop.fs.Path(args.checkpoint.rstrip("/").rsplit("/", 1)[0] + "/_READY")
            fs = marker.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
            if not fs.exists(marker):
                raise RuntimeError("Complete the Raw bootstrap before loading this checkpoint layout")
        reader, registry = input_clients(spark, config, os.environ)
        options = postgres_options(os.environ)
        run_stream(reader, registry, config, args.checkpoint)
        spark.conf.set("spark.sql.adaptive.enabled", "true")
        if args.require_cdc_ready:
            require_cdc_ready(spark, config, os.environ)
        run_snapshots(spark, config, options)
        if args.require_cdc_ready:
            publish_boundary(spark, config, args.checkpoint, os.environ["AMPERE_RAW_PUBLICATION_ID"])
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
