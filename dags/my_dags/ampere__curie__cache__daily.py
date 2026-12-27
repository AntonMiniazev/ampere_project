"""Airflow DAG to refresh the active Curie cache after the Ampere v2 cutover."""

from utils.ampere_downstream_dag import build_curie_dag


dag = build_curie_dag()
