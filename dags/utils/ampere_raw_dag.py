"""Source to Raw orchestration and shared bootstrap scheduling."""

import json
from datetime import date, datetime, timedelta
from pathlib import Path
from uuid import UUID

from airflow.providers.standard.operators.python import ShortCircuitOperator
from airflow.sdk import DAG, get_current_context, task
from utils.ampere_publication_dag import handoff, publication_id
from utils.ampere_v2_images import image_override_param
from utils.safe_spark_kubernetes import SafeSparkKubernetesOperator

# A dedicated one-slot pool serializes the loader and bootstrap tasks.
RAW_POOL = "ampere_raw_mutation"
RAW_SETTINGS = {
    "namespace": "ampere",
    "checkpoint": "s3a://ampere-raw/checkpoints/ampere_raw/tables",
    "warehouse": "ampere-raw",
    "service_account": "spark-operator-spark",
    "stream_config_map": "ampere-raw-config",
    "lakekeeper_uri": "http://lakekeeper.ampere.svc.cluster.local:8181/catalog",
    "lakekeeper_oauth_uri": "https://login.microsoftonline.com/2ffd8fbf-1421-46ed-9e6b-021c955dbe34/oauth2/v2.0/token",
    "lakekeeper_scope": "api://4120baf5-d479-464e-8c83-a96b5d475fdf/.default",
    "lakekeeper_secret": "lakekeeper-spark-client",
    "minio_endpoint": "http://minio.ampere.svc.cluster.local:9000",
    "minio_ssl_enabled": "false",
    "minio_secret": "minio-creds",
    "kafka_tls_secret": "ampere-source-spark",
    "kafka_ca_secret": "ampere-cdc-cluster-ca-cert",
    "kafka_broker": "ampere-cdc-kafka-bootstrap.ampere.svc:9094",
    "registry_api_base": "https://apicurio-registry.ampere.svc:8443/apis/registry/v3",
    "registry_ca_secret": "apicurio-registry-tls",
    "registry_secret": "apicurio-reader",
    "registry_password_key": "password",
    "pg_host": "postgres-service.ampere.svc.cluster.local",
    "pg_port": "5432",
    "pg_database": "ampere_db",
}


def raw_task() -> SafeSparkKubernetesOperator:
    """Submit a single non-deferrable SparkApplication under the Raw pool."""
    return SafeSparkKubernetesOperator(
        task_id="load__ampere_raw",
        pool=RAW_POOL,
        namespace="ampere",
        application_file="ampere_raw_cdc_template.yaml",
        kubernetes_conn_id="kubernetes_default",
        get_logs=True,
        log_events_on_failure=True,
        deferrable=False,
        retries=2,
        retry_delay=timedelta(minutes=2),
        do_xcom_push=False,
    )


def _daily_intent() -> bool:
    """Enable the daily edge only for an explicitly identified daily load."""
    return (get_current_context()["dag_run"].conf or {}).get("intent") == "daily_generation"


@task
def validate_cdc_sample() -> dict[str, str]:
    """Validate generator metadata before scheduling a sampled Raw load."""
    if not _daily_intent():
        return {"order_id": "", "order_date": ""}
    conf = get_current_context()["dag_run"].conf
    payload = conf.get("cdc_sample")
    sample = json.loads(payload) if isinstance(payload, str) else payload
    if not isinstance(sample, dict) or not {"batch_id", "order_id", "order_date"} <= sample.keys():
        raise ValueError("A daily Raw run requires a committed generation sample")
    UUID(sample["batch_id"])
    day = date.fromisoformat(sample["order_date"])
    order_id = sample["order_id"]
    if order_id is not None and (type(order_id) is not int or order_id < 1):
        raise ValueError("Expected a positive sample order ID or an explicitly empty day")
    return {"order_id": str(order_id) if order_id is not None else "", "order_date": day.isoformat()}


def build_raw_dag(tags: list[str], schedule: str | None) -> DAG:
    """Build the load DAG for manual and upstream triggers."""
    with DAG(
        dag_id="ampere__raw__source_to_iceberg",
        start_date=datetime(2026, 1, 1),
        schedule=schedule,
        catchup=False,
        max_active_runs=1,
        user_defined_macros={"raw": RAW_SETTINGS, "publication_id": publication_id},
        params={"image_override": image_override_param("ampere-raw")},
        template_searchpath=str(Path(__file__).resolve().parents[1] / "sparkapplications"),
        tags=tags,
    ) as dag:
        ready = ShortCircuitOperator(task_id="check__daily_intent", python_callable=_daily_intent)
        validate_cdc_sample() >> raw_task() >> ready >> handoff("bronze", "ampere__bronze__raw_to_iceberg__daily")
    return dag
