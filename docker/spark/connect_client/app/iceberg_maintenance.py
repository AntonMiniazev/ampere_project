"""Run weekly housekeeping in a cluster SparkApplication."""

import argparse
import logging
import os
from datetime import UTC, datetime

from iceberg_housekeeping_connect import CATALOGS, RAW_CATALOG, run_housekeeping
from pyspark.sql import SparkSession


def main() -> None:
    """Configure the selected catalogs using driver-only Lakekeeper credentials."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("housekeeping", "housekeeping-v2-raw"))
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO)
    spark = SparkSession.builder.getOrCreate()
    try:
        credential = os.environ["LAKEKEEPER_CLIENT_ID"] + ":" + os.environ["LAKEKEEPER_CLIENT_SECRET"]
        v2_raw = args.action == "housekeeping-v2-raw"
        for catalog in (RAW_CATALOG if v2_raw else CATALOGS).values():
            spark.conf.set(f"spark.sql.catalog.{catalog}.credential", credential)
        run_housekeeping(spark, as_of=datetime.now(UTC), dry_run=args.dry_run, v2_raw=v2_raw)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
