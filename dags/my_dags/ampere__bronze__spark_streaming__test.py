"""Manually run an isolated Bronze streaming candidate."""

from datetime import datetime, timedelta
from pathlib import Path

from airflow.sdk import DAG, Param
from utils.ampere_downstream_dag import WAREHOUSES
from utils.ampere_raw_dag import RAW_POOL, RAW_SETTINGS
from utils.ampere_v2_images import image_override_param
from utils.safe_spark_kubernetes import SafeSparkKubernetesOperator

with DAG(
    dag_id="ampere__bronze__spark_streaming__test",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    template_searchpath=str(Path(__file__).resolve().parents[1] / "sparkapplications"),
    user_defined_macros={"storage": RAW_SETTINGS, "downstream_warehouses": WAREHOUSES},
    tags=["layer:bronze", "format:iceberg", "system:spark", "mode:test"],
    params={
        "image_override": image_override_param("ampere-bronze", required=True),
        "table": Param("order_product", type="string", pattern="^[a-z][a-z_]*$", description="Raw table name or all"),
        "compare": Param("published", enum=["published", "rebuild", "off"], type="string"),
    },
) as dag:
    SafeSparkKubernetesOperator(
        task_id="load__ampere_bronze_streaming_test",
        namespace=RAW_SETTINGS["namespace"],
        application_file="ampere_bronze_streaming_test.yaml",
        pool=RAW_POOL,
        kubernetes_conn_id="kubernetes_default",
        get_logs=True,
        log_events_on_failure=True,
        do_xcom_push=False,
        deferrable=False,
        execution_timeout=timedelta(hours=8),
        startup_timeout_seconds=600,
    )
