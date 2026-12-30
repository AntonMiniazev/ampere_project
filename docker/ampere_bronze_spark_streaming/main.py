"""Run isolated AvailableNow queries against Ampere Raw."""

from argparse import ArgumentParser
from functools import partial
import os
from time import monotonic

from pyspark.sql import SparkSession

from ampere_bronze.iceberg import BRONZE_CATALOG, FACT_TABLES, RAW_CATALOG, Table, current_version
from ampere_bronze.main import table_specs
from ampere_bronze_spark_streaming.compare import compare_rows, published_tables
from ampere_bronze_spark_streaming.sink import process_batch, provision, trial_table

ROOT = "s3a://ampere-bronze/experiments/bronze-streaming/v1"


def bind_checkpoint(spark: SparkSession, table: Table, source: dict, target: dict) -> str:
    """Bind the checkpoint to both Iceberg identities without tracking input offsets."""
    root = f"{ROOT}/{table.name}"
    path = spark._jvm.org.apache.hadoop.fs.Path
    fs = path(root).getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    identity = path(f"{root}/_identity/{source['uuid']}-{target['uuid']}")
    if not fs.exists(identity):
        if target["snapshot_id"] is not None or fs.exists(path(root)):
            raise RuntimeError(f"Missing or mismatched trial identity at {root}")
        if not fs.createNewFile(identity):
            raise RuntimeError(f"Could not bind {root}")
    if target["snapshot_id"] is not None:
        # Offsets precede the sink commit. The final commit log can lag after a crash.
        offsets = path(f"{root}/offsets")
        if not fs.exists(path(f"{root}/metadata")) or not fs.exists(offsets) or not any(
            entry.getPath().getName().isdigit() for entry in fs.listStatus(offsets)
        ):
            raise RuntimeError(f"Established trial target has lost its checkpoint at {root}")
    return root


def run_table(spark: SparkSession, table: Table, reference: dict | None, compare: bool) -> None:
    source = current_version(spark, table.source)
    provision(spark, table)
    test = trial_table(table)
    target = current_version(spark, test.target)
    checkpoint = bind_checkpoint(spark, table, source, target)
    print(f"Trial {test.target} source={source} target={target} checkpoint={checkpoint}", flush=True)
    started = monotonic()
    events = spark.readStream.format("iceberg").load(table.source)
    query = (
        events.writeStream.queryName(test.bronze.name)
        .option("checkpointLocation", checkpoint)
        .foreachBatch(partial(process_batch, table=table))
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    print(f"Stream {table.name} completed in {monotonic() - started:.1f}s", flush=True)
    if current_version(spark, table.source) != source:
        raise RuntimeError(f"Raw changed during {table.name} trial, rerun at a stable boundary")
    if compare:
        compare_rows(spark, table, source, reference)


def main() -> None:
    tables = sorted(table_specs(), key=lambda table: table.name in FACT_TABLES)
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--table", choices=["all", *(table.name for table in tables)], default="order_product")
    parser.add_argument("--compare", choices=["published", "rebuild", "off"], default="published")
    args = parser.parse_args()
    spark = SparkSession.builder.appName("ampere-bronze-streaming-test").getOrCreate()
    try:
        credential = os.environ["LAKEKEEPER_CLIENT_ID"] + ":" + os.environ["LAKEKEEPER_CLIENT_SECRET"]
        for catalog, warehouse in ((RAW_CATALOG, "ampere-raw"), (BRONZE_CATALOG, "ampere-bronze")):
            if spark.conf.get(f"spark.sql.catalog.{catalog}.warehouse") != warehouse:
                raise ValueError(f"Expected {warehouse} for {catalog}")
            spark.conf.set(f"spark.sql.catalog.{catalog}.credential", credential)
        published = published_tables() if args.compare == "published" else {}
        for table in tables:
            if args.table in ("all", table.name):
                run_table(spark, table, published.get(table.name), args.compare != "off")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
