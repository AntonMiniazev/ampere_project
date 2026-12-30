"""Read a production reference without modifying publication state."""

import psycopg
from pyspark.sql import SparkSession

from ampere_bronze.iceberg import Table, latest_events, read_version
from ampere_bronze_spark_streaming.sink import trial_table


def published_tables() -> dict:
    with psycopg.connect(connect_timeout=15) as connection:
        connection.read_only = True
        row = connection.execute("""
            SELECT output FROM ampere_pipeline.publications
            WHERE layer = 'bronze' AND completed_at IS NOT NULL
            ORDER BY seq DESC LIMIT 1
        """).fetchone()
    return row[0]["tables"] if row else {}


def compare_rows(spark: SparkSession, table: Table, source: dict, reference: dict | None) -> None:
    """Compare business rows as multisets so duplicate rows also fail parity."""
    if reference and (reference["raw_uuid"], reference["raw_snapshot_id"]) == (
        source["uuid"], source["snapshot_id"]
    ):
        print(f"Comparing {table.name} to published snapshot {reference['snapshot_id']}", flush=True)
        expected = read_version(spark, table.target, reference)
    else:
        print(f"Reconstructing {table.name} from Raw snapshot {source['snapshot_id']}", flush=True)
        raw = read_version(spark, table.source, source, current=source)
        expected = latest_events(raw, table).where("_op <> 'd'")

    expected = expected.select(*table.columns)
    actual = spark.table(trial_table(table).target).select(*table.columns)
    missing = expected.exceptAll(actual).count()
    extra = actual.exceptAll(expected).count()
    if missing or extra:
        raise ValueError(f"{table.name} failed parity: missing={missing} extra={extra}")
    print(f"{table.name} matched all expected business rows", flush=True)
