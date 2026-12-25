"""Airflow DAG to run the backfill profile of the Ampere Raw Spark application."""

from utils.ampere_raw_dag import build_raw_dag

SCHEDULE = None
TAGS = ["layer:raw", "system:spark", "mode:backfill", "generation:v2"]
dag = build_raw_dag("backfill", TAGS, SCHEDULE)
