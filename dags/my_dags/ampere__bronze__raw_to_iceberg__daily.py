"""Airflow DAG to apply available Raw changes to Ampere Bronze."""

from utils.ampere_downstream_dag import build_bronze_dag


dag = build_bronze_dag(full_rebuild=False)
