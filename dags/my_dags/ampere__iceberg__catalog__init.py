"""Airflow DAG for Iceberg catalog-init through PyIceberg."""

from datetime import datetime, timedelta

from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.sdk import DAG

from utils.ampere_airflow_shared_configs import iceberg_admin_pod_config
from utils.ampere_dag_config import ICEBERG_MUTATION_POOL, standard_default_args

DAG_ID = "ampere__iceberg__catalog__init"

with DAG(
    dag_id=DAG_ID,
    default_args=standard_default_args(retries=1),
    schedule=None,
    start_date=datetime(2025, 8, 24),
    tags=["layer:catalog", "format:iceberg", "system:python", "mode:manual"],
    catchup=False,
    max_active_runs=1,
) as dag:
    KubernetesPodOperator(
        task_id="initialize__iceberg__catalog_from_contract_v7",
        name="ampere-iceberg-catalog-init",
        pool=ICEBERG_MUTATION_POOL,
        kubernetes_conn_id="kubernetes_default",
        execution_timeout=timedelta(hours=1),
        startup_timeout_seconds=600,
        log_events_on_failure=True,
        do_xcom_push=False,
        **iceberg_admin_pod_config(reset_raw=False),
    )
