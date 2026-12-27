"""Airflow DAG to rebuild the Ampere Gold publication."""

from utils.ampere_downstream_dag import build_dbt_dag


dag = build_dbt_dag("gold", full_rebuild=True)
