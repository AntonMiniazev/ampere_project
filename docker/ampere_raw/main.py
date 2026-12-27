"""Drain Kafka and then observe each PostgreSQL dictionary in the same Spark job."""

import json
import logging
import os
from argparse import ArgumentParser
from datetime import UTC, datetime
from pathlib import Path
from time import monotonic
from urllib.parse import urlsplit

from pyspark.sql import SparkSession

from ampere_raw.config import RawConfig, load_config
from ampere_raw.contracts import TableSpec, build_specs
from ampere_raw.models import project_stream
from ampere_raw.readers import (
    KafkaReader,
    RegistryClient,
    dictionary_specs,
    input_clients,
    postgres_options,
    read_snapshot,
)
from ampere_raw.writers import raw_events, write_snapshot
from tools.contracts.ampere_contract import load_contract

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
    started = monotonic()
    spark = reader.spark
    previous = f"{checkpoint}/{spec.name}"
    native = f"{checkpoint}/native/{spec.name}"
    offsets = cutover_offsets(spark, previous, native, topic)
    logger.info("CDC start table=%s", spec.name)
    stream = reader.stream([topic], config, starting_offsets=offsets)
    events = project_stream(stream, registry, topic, spec, max_schema_ids=config.registry.max_schema_ids)
    # The table is created by bootstrap. The native sink owns the batch commit.
    target = f"`{config.iceberg.catalog}`.`{config.iceberg.namespace}`.`{spec.name}`"
    query = (
        raw_events(events, spec)
        .writeStream.queryName(f"{config.streaming.query_name}_{spec.name}")
        .option("checkpointLocation", native)
        .trigger(availableNow=True)
        .format("iceberg")
        .outputMode("append")
        .toTable(target)
    )
    query.awaitTermination()
    logger.info("CDC complete table=%s seconds=%.1f", spec.name, monotonic() - started)


def cutover_offsets(spark: SparkSession, previous: str, native: str, topic: str) -> str | None:
    """Seed a new sink only from a fully committed legacy checkpoint."""
    jvm = spark._jvm
    hadoop = spark.sparkContext._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path
    fs = path(previous).getFileSystem(hadoop)
    if fs.exists(path(f"{native}/sources/0/0")) or not fs.exists(path(previous)):
        return None

    def latest(directory: str) -> int | None:
        folder = path(f"{previous}/{directory}")
        if not fs.exists(folder):
            return None
        batches = (status.getPath().getName() for status in fs.listStatus(folder))
        return max((int(batch) for batch in batches if batch.isascii() and batch.isdecimal()), default=None)

    committed = latest("commits")
    if latest("offsets") != committed:
        raise RuntimeError(f"Finish the outstanding MERGE batch before moving {topic} to append")
    if committed is None:
        return None
    reader = jvm.java.io.BufferedReader(
        jvm.java.io.InputStreamReader(fs.open(path(f"{previous}/offsets/{committed}")), "UTF-8")
    )
    try:
        if reader.readLine() != "v1":
            raise ValueError(f"Unsupported Spark offset log version for {topic}")
        reader.readLine()  # Batch metadata precedes the single Kafka source offset.
        offsets = json.loads(reader.readLine())
        partitions = offsets.get(topic, {})
        if reader.readLine() is not None or set(offsets) != {topic} or not partitions or any(
            type(offset) is not int or offset < 0 for offset in partitions.values()
        ):
            raise ValueError(f"Unexpected Kafka offsets in checkpoint for {topic}")
        return json.dumps(offsets)
    finally:
        reader.close()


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
        run_snapshots(spark, config, options)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
