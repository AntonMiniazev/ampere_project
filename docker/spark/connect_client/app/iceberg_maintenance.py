"""Run weekly housekeeping in a cluster SparkApplication."""

import argparse
import logging
import os
from datetime import UTC, datetime

from iceberg_housekeeping_connect import CATALOGS, run_housekeeping
from pyspark.sql import SparkSession


def main() -> None:
    """Configure the four legacy catalogs using driver-only Lakekeeper credentials."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("housekeeping",))
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO)
    spark = SparkSession.builder.getOrCreate()
    try:
        credential = os.environ["LAKEKEEPER_CLIENT_ID"] + ":" + os.environ["LAKEKEEPER_CLIENT_SECRET"]
        for catalog in CATALOGS.values():
            spark.conf.set(f"spark.sql.catalog.{catalog}.credential", credential)
        run_housekeeping(spark, as_of=datetime.now(UTC), dry_run=args.dry_run)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
