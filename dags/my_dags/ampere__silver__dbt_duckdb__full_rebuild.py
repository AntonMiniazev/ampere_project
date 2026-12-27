"""Airflow DAG to rebuild the Ampere Silver publication."""

from utils.ampere_downstream_dag import build_dbt_dag


dag = build_dbt_dag("silver", full_rebuild=True)
