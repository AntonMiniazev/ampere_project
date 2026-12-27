"""Airflow DAG to rebuild Ampere Bronze from a frozen Raw input."""

from utils.ampere_downstream_dag import build_bronze_dag


dag = build_bronze_dag(full_rebuild=True)
