"""Airflow DAG for Iceberg housekeeping through Spark Operator."""

from datetime import datetime, timedelta

from airflow.sdk import DAG

from utils.ampere_dag_config import ICEBERG_MUTATION_POOL, spark_template_paths, standard_default_args
from utils.ampere_raw_dag import RAW_POOL, RAW_SETTINGS
from utils.safe_spark_kubernetes import SafeSparkKubernetesOperator

DAG_ID = "ampere__housekeeping__iceberg_metadata__weekly"

with DAG(
    dag_id=DAG_ID,
    default_args=standard_default_args(retries=1),
    schedule=None,
    start_date=datetime(2025, 8, 24),
    tags=["layer:housekeeping", "format:iceberg", "system:spark", "mode:weekly"],
    catchup=False,
    max_active_runs=1,
    template_searchpath=spark_template_paths(__file__),
    user_defined_macros={"storage": RAW_SETTINGS, "maintenance_action": "housekeeping"},
) as dag:
    legacy = SafeSparkKubernetesOperator(
        task_id="clean__iceberg__expired_snapshots_and_orphans",
        pool=ICEBERG_MUTATION_POOL,
        namespace="ampere",
        application_file="iceberg_maintenance.yaml",
        kubernetes_conn_id="kubernetes_default",
        execution_timeout=timedelta(hours=6),
        startup_timeout_seconds=600,
        deferrable=False,
        get_logs=True,
        log_events_on_failure=True,
        do_xcom_push=False,
    )

    raw = SafeSparkKubernetesOperator(
        task_id="compact__ampere_raw",
        pool=RAW_POOL,
        namespace="ampere",
        application_file="iceberg_maintenance.yaml",
        params={"maintenance_action": "housekeeping-v2-raw"},
        kubernetes_conn_id="kubernetes_default",
        execution_timeout=timedelta(hours=6),
        startup_timeout_seconds=600,
        deferrable=False,
        get_logs=True,
        log_events_on_failure=True,
        do_xcom_push=False,
    )
    legacy >> raw
