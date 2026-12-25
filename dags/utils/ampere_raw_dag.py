"""Shared manual Source to Raw DAGs and bootstrap scheduling."""

from datetime import datetime

from airflow.sdk import DAG

from utils.ampere_dag_config import spark_template_paths
from utils.safe_spark_kubernetes import SafeSparkKubernetesOperator

# A dedicated one-slot pool serializes both writers and the bootstrap tasks.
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


def raw_task(*, profile: str) -> SafeSparkKubernetesOperator:
    """Submit a single non-deferrable SparkApplication under the Raw pool."""
    if profile not in {"backfill", "daily", "reset"}:
        raise ValueError("Unknown Raw action")
    reset = profile == "reset"
    return SafeSparkKubernetesOperator(
        task_id="reset__ampere_raw" if reset else f"load__ampere_raw__{profile}",
        pool=RAW_POOL,
        namespace="ampere",
        application_file="ampere_raw_reset.yaml" if reset else "ampere_raw_cdc_template.yaml",
        trigger_rule="none_failed_min_one_success" if reset else "all_success",
        kubernetes_conn_id="kubernetes_default",
        get_logs=True,
        log_events_on_failure=True,
        deferrable=False,
        retries=0,
        do_xcom_push=False,
    )


def build_raw_dag(profile: str, tags: list[str], schedule: str | None) -> DAG:
    """Build an independently triggered load without changing the daily chain."""
    with DAG(
        dag_id=f"ampere__raw__source_to_iceberg__{profile}",
        start_date=datetime(2026, 1, 1),
        schedule=schedule,
        catchup=False,
        max_active_runs=1,
        user_defined_macros={"raw": {**RAW_SETTINGS, "profile": profile, "run_suffix": profile}},
        template_searchpath=spark_template_paths(__file__),
        tags=tags,
    ) as dag:
        raw_task(profile=profile)
    return dag
