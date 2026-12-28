"""Airflow DAG for Iceberg housekeeping through Spark Operator."""

from datetime import datetime, timedelta
from pathlib import Path

from airflow.sdk import DAG

from utils.ampere_raw_dag import RAW_POOL, RAW_SETTINGS
from utils.safe_spark_kubernetes import SafeSparkKubernetesOperator

DAG_ID = "ampere__housekeeping__iceberg_metadata__weekly"

with DAG(
    dag_id=DAG_ID,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    schedule=None,
    start_date=datetime(2025, 8, 24),
    tags=["layer:housekeeping", "format:iceberg", "system:spark", "mode:weekly", "generation:v2"],
    catchup=False,
    max_active_runs=1,
    template_searchpath=str(Path(__file__).resolve().parents[1] / "sparkapplications"),
    user_defined_macros={"storage": RAW_SETTINGS},
) as dag:
    SafeSparkKubernetesOperator(
        task_id="compact__ampere_raw",
        pool=RAW_POOL,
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
