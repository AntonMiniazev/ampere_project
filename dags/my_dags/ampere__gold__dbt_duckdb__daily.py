"""Airflow DAG to publish incremental Ampere Gold changes."""

from utils.ampere_downstream_dag import build_dbt_dag


dag = build_dbt_dag("gold", full_rebuild=False)
