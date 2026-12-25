"""Airflow DAG to run the daily profile of the Ampere Raw Spark application."""

from utils.ampere_raw_dag import build_raw_dag

SCHEDULE = None
TAGS = ["layer:raw", "system:spark", "mode:daily", "generation:v2"]
dag = build_raw_dag("daily", TAGS, SCHEDULE)
