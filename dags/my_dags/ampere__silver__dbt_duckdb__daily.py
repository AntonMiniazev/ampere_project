"""Airflow DAG to publish incremental Ampere Silver changes."""

from utils.ampere_downstream_dag import build_dbt_dag


dag = build_dbt_dag("silver", full_rebuild=False)
