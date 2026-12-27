"""Airflow DAG to drain available Source to Raw changes."""

from utils.ampere_raw_dag import build_raw_dag

SCHEDULE = None
TAGS = ["layer:raw", "system:spark", "generation:v2"]
dag = build_raw_dag(TAGS, SCHEDULE)
