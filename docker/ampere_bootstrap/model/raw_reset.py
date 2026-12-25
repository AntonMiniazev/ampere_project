"""Reset only the parallel Raw contract, using the Raw Spark image."""

import argparse
import os

CATALOG = "iceberg_ampere_raw"
WAREHOUSE = "ampere-raw"
CHECKPOINTS = "s3a://ampere-raw/checkpoints/ampere_raw"
READY = CHECKPOINTS + "/_READY"


def checkpoint_path(spark, location):
    """Resolve the dedicated checkpoint location through Spark's configured S3A client."""
    path = spark._jvm.org.apache.hadoop.fs.Path(location)
    return path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()), path


def reset_raw(spark, contract, create_table) -> None:
    """Purge only owned tables and checkpoints, then recreate and validate the contract."""
    tables = contract.layer_tables("ampere_raw")
    if spark.conf.get(f"spark.sql.catalog.{CATALOG}.warehouse") != WAREHOUSE:
        raise ValueError("Refusing to reset another warehouse")
    if not tables or any(t.namespace != "ampere_raw" or t.layer != "ampere_raw" for t in tables):
        raise ValueError("Invalid Raw contract")
    namespace = f"{CATALOG}.ampere_raw"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
    fs, root = checkpoint_path(spark, CHECKPOINTS)
    _, ready = checkpoint_path(spark, READY)
    if fs.exists(ready) and not fs.delete(ready, False):
        raise RuntimeError("Cannot invalidate Raw readiness")
    for table in tables:
        spark.sql(f"DROP TABLE IF EXISTS {namespace}.`{table.name}` PURGE")
    if fs.exists(root) and not fs.delete(root, True):
        raise RuntimeError("Failed to clear the Raw checkpoint prefix")
    if fs.exists(root):
        raise RuntimeError("Raw checkpoints still exist")
    for table in tables:
        create_table(spark, contract, table)
    if not fs.createNewFile(ready):
        raise RuntimeError("Could not publish Raw readiness")


def main() -> None:
    """Run as a separate Spark stage with no source or Kafka credentials."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--confirm-reset-ampere-raw", action="store_true", required=True)
    parser.parse_args()

    from initialize_iceberg_catalog import _create_table
    from pyspark.sql import SparkSession
    from tools.contracts.ampere_contract import load_contract

    spark = SparkSession.builder.getOrCreate()
    try:
        spark.conf.set(
            f"spark.sql.catalog.{CATALOG}.credential",
            os.environ["LAKEKEEPER_CLIENT_ID"] + ":" + os.environ["LAKEKEEPER_CLIENT_SECRET"],
        )
        reset_raw(spark, load_contract(), _create_table)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
