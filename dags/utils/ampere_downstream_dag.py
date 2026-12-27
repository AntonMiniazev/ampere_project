"""Build the independent Ampere v2 Bronze, Silver and Gold DAGs."""

from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.providers.cncf.kubernetes.secret import Secret
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import BranchPythonOperator, ShortCircuitOperator
from airflow.sdk import DAG, Param, Variable, get_current_context
from kubernetes.client import (
    V1ConfigMapVolumeSource,
    V1Container,
    V1EmptyDirVolumeSource,
    V1LocalObjectReference,
    V1PersistentVolumeClaimVolumeSource,
    V1ResourceRequirements,
    V1Volume,
    V1VolumeMount,
)

from utils.ampere_curie_refresh import REFRESH_COMMAND
from utils.ampere_publication_dag import INPUT_ID, PUBLICATION_ID, handoff, input_publication_id, publication_id
from utils.ampere_raw_dag import RAW_POOL, RAW_SETTINGS
from utils.ampere_v2_images import image_override_param, release_image
from utils.safe_spark_kubernetes import SafeSparkKubernetesOperator

WAREHOUSES = {layer: f"ampere-{layer}" for layer in ("bronze", "silver", "gold")}
WAREHOUSE_ENV = {
    "ICEBERG_RAW_WAREHOUSE": RAW_SETTINGS["warehouse"],
    **{f"ICEBERG_{layer.upper()}_WAREHOUSE": warehouse for layer, warehouse in WAREHOUSES.items()},
}
PG_ENV = {f"PG{key.upper()}": RAW_SETTINGS[f"pg_{key}"] for key in ("host", "port", "database")}
PG_SECRETS = [Secret("env", "PGUSER", "pguser", "pguser"), Secret("env", "PGPASSWORD", "pgpass", "pgpass")]
LAKEKEEPER_ENV = {
    "LAKEKEEPER_URI": RAW_SETTINGS["lakekeeper_uri"],
    "LAKEKEEPER_OAUTH_URI": RAW_SETTINGS["lakekeeper_oauth_uri"],
    "LAKEKEEPER_SCOPE": RAW_SETTINGS["lakekeeper_scope"],
}
NODE4 = {"kubernetes.io/hostname": "ampere-k8s-node4"}
BOOTSTRAP_IMAGE = "ampere-bootstrap"
SILVER_DAILY = "ampere__silver__dbt_duckdb__daily"
GOLD_DAILY = "ampere__gold__dbt_duckdb__daily"
CURIE_DAILY = "ampere__curie__cache__daily"
CURIE_ENABLE_VARIABLE = "ampere_curie_cache_enabled"


def cache_refresh_enabled() -> bool:
    """Keep the cache handoff closed until deliberate cutover."""
    return str(Variable.get(CURIE_ENABLE_VARIABLE, default="false")).strip().lower() == "true"


def _choose_compaction() -> str:
    """Only submit downstream compaction when requested for this run."""
    if get_current_context()["params"]["compact_downstream"]:
        return "compact__ampere_downstream"
    return "skip__ampere_downstream_compaction"


def _new_dag(layer: str, integration: str, mode: str, image: str) -> DAG:
    """Create a manually initiated or upstream-triggered v2 layer DAG."""
    return DAG(
        dag_id=f"ampere__{layer}__{integration}__{mode}",
        start_date=datetime(2026, 1, 1),
        schedule=None,
        catchup=False,
        max_active_runs=1,
        is_paused_upon_creation=True,
        template_searchpath=str(Path(__file__).resolve().parents[1] / "sparkapplications"),
        user_defined_macros={
            "publication_id": publication_id,
            "input_publication_id": input_publication_id,
            "storage": RAW_SETTINGS,
            "downstream_warehouses": WAREHOUSES,
        },
        tags=["generation:v2", "format:iceberg", f"layer:{layer}", f"system:{integration}", f"mode:{mode}"],
        params={
            "image_override": image_override_param(image),
            **(
                {"bootstrap_image_override": image_override_param(BOOTSTRAP_IMAGE)}
                if mode == "full_rebuild"
                else {}
            ),
            **(
                {
                    "compact_downstream": Param(False, type="boolean", description="Compact downstream tables after Gold."),
                    "bronze_image_override": image_override_param("ampere-bronze"),
                }
                if layer == "gold" and mode == "daily"
                else {}
            ),
        },
    )


def _lakekeeper_secrets(name: str) -> list[Secret]:
    return [
        Secret("env", "LAKEKEEPER_CLIENT_ID", name, "client-id"),
        Secret("env", "LAKEKEEPER_CLIENT_SECRET", name, "client-secret"),
    ]


def _initialize_layer(layer: str) -> KubernetesPodOperator:
    """Create the selected downstream tables before the explicit full rebuild."""
    return KubernetesPodOperator(
        task_id=f"initialize__ampere_{layer}",
        name=f"ampere-{layer}-initialize",
        image=release_image(BOOTSTRAP_IMAGE, override_param="bootstrap_image_override"),
        cmds=["python", "-m", "ampere_bootstrap.initialize_downstream"],
        arguments=["--layers", f"ampere_{layer}"],
        secrets=_lakekeeper_secrets(RAW_SETTINGS["lakekeeper_secret"]),
        env_vars={**LAKEKEEPER_ENV, **WAREHOUSE_ENV},
        container_resources=V1ResourceRequirements(
            requests={"cpu": "200m", "memory": "256Mi"}, limits={"cpu": "1", "memory": "512Mi"}
        ),
        namespace=RAW_SETTINGS["namespace"],
        node_selector=NODE4,
        image_pull_secrets=[V1LocalObjectReference(name="ghcr-pull")],
        pool=RAW_POOL,
        get_logs=True,
        log_events_on_failure=True,
        execution_timeout=timedelta(minutes=10),
        startup_timeout_seconds=300,
        deferrable=False,
    )


def _bronze_spark_task(task_id: str) -> SafeSparkKubernetesOperator:
    return SafeSparkKubernetesOperator(
        task_id=task_id,
        namespace=RAW_SETTINGS["namespace"],
        application_file="ampere_bronze_template.yaml",
        pool=RAW_POOL,
        kubernetes_conn_id="kubernetes_default",
        get_logs=True,
        log_events_on_failure=True,
        do_xcom_push=False,
        deferrable=False,
        execution_timeout=timedelta(hours=8),
        startup_timeout_seconds=600,
    )


def build_bronze_dag(*, full_rebuild: bool) -> DAG:
    """Run Bronze dimensions and facts in two sequential Spark applications."""
    mode = "full_rebuild" if full_rebuild else "daily"
    with _new_dag("bronze", "raw_to_iceberg", mode, "ampere-bronze") as dag:
        dimensions = _bronze_spark_task("load__ampere_bronze_dimensions")
        facts = _bronze_spark_task("load__ampere_bronze_facts")
        dimensions >> facts
        if full_rebuild:
            _initialize_layer("bronze") >> dimensions
        else:
            facts >> handoff("silver", SILVER_DAILY)
    return dag


def _dbt_pod(layer: str, *, full_rebuild: bool) -> KubernetesPodOperator:
    resource_requests = {
        "cpu": "2",
        "memory": "6Gi" if full_rebuild else "2Gi",
        "ephemeral-storage": "16Gi" if full_rebuild else "4Gi",
    }
    resource_limits = {
        "cpu": "4",
        "memory": "11Gi" if full_rebuild else "10Gi",
        "ephemeral-storage": "24Gi" if full_rebuild else "12Gi",
    }
    return KubernetesPodOperator(
        task_id=f"build__ampere_{layer}",
        name=f"ampere-dbt-{layer}",
        image=release_image("ampere-dbt"),
        env_vars={
            **WAREHOUSE_ENV,
            **PG_ENV,
            **LAKEKEEPER_ENV,
            "LAKEKEEPER_CATALOG_URI": RAW_SETTINGS["lakekeeper_uri"],
            "MINIO_S3_ENDPOINT": RAW_SETTINGS["minio_endpoint"],
            "ICEBERG_LAYER": layer,
            "ICEBERG_RUN_MODE": "full_history" if full_rebuild else "daily_refresh",
            "AMPERE_PUBLICATION_ID": PUBLICATION_ID,
            "AMPERE_INPUT_PUBLICATION_ID": INPUT_ID,
            "DBT_THREADS": "1",
            "DUCKDB_WORKER_THREADS": "2",
            "DUCKDB_MEMORY_LIMIT": "7GB" if full_rebuild or layer == "silver" else "4GB",
            "DUCKDB_MAX_TEMP_DIRECTORY_SIZE": "12GB" if full_rebuild else "8GB",
            "DUCKDB_SCRATCH_ROOT": "/app/artifacts",
            "DUCKDB_EXTENSION_DIRECTORY": "/app/duckdb_extensions",
            "DUCKDB_CA_CERT_FILE": "/etc/ampere-ca-bundle/ca.crt",
            "ICEBERG_FULL_STAGE_MIN_FREE_GB": "16" if full_rebuild else "4",
        },
        secrets=[
            *PG_SECRETS,
            *_lakekeeper_secrets("lakekeeper-dbt-client"),
            Secret("env", "MINIO_ACCESS_KEY", RAW_SETTINGS["minio_secret"], "MINIO_ACCESS_KEY"),
            Secret("env", "MINIO_SECRET_KEY", RAW_SETTINGS["minio_secret"], "MINIO_SECRET_KEY"),
        ],
        init_containers=[
            V1Container(
                name="combine-ca-bundle",
                image="alpine:3.22",
                command=["sh", "-ec"],
                args=["cat /etc/ssl/certs/ca-certificates.crt /etc/ampere-local-ca/ca.crt > /etc/ampere-ca-bundle/ca.crt"],
                volume_mounts=[
                    V1VolumeMount(name="local-ca-public", mount_path="/etc/ampere-local-ca", read_only=True),
                    V1VolumeMount(name="combined-ca-bundle", mount_path="/etc/ampere-ca-bundle"),
                ],
            )
        ],
        volumes=[
            V1Volume(name="local-ca-public", config_map=V1ConfigMapVolumeSource(name="local-ca-public")),
            V1Volume(name="combined-ca-bundle", empty_dir=V1EmptyDirVolumeSource()),
            V1Volume(name="dbt-scratch", empty_dir=V1EmptyDirVolumeSource(size_limit=resource_limits["ephemeral-storage"])),
            V1Volume(
                name="ivy-cache",
                persistent_volume_claim=V1PersistentVolumeClaimVolumeSource(claim_name="ivy-cache", read_only=True),
            ),
        ],
        volume_mounts=[
            V1VolumeMount(name="combined-ca-bundle", mount_path="/etc/ampere-ca-bundle", read_only=True),
            # dbt's DuckDB driver also reads the container's system trust bundle.
            V1VolumeMount(
                name="combined-ca-bundle",
                mount_path="/etc/ssl/certs/ca-certificates.crt",
                sub_path="ca.crt",
                read_only=True,
            ),
            V1VolumeMount(name="dbt-scratch", mount_path="/app/artifacts"),
            V1VolumeMount(
                name="ivy-cache",
                mount_path="/app/duckdb_extensions",
                sub_path="shared-duckdb-extensions",
                read_only=True,
            ),
        ],
        container_resources=V1ResourceRequirements(requests=resource_requests, limits=resource_limits),
        namespace=RAW_SETTINGS["namespace"],
        node_selector=NODE4,
        image_pull_secrets=[V1LocalObjectReference(name="ghcr-pull")],
        service_account_name=RAW_SETTINGS["service_account"],
        pool=RAW_POOL,
        get_logs=True,
        log_events_on_failure=True,
        on_finish_action="delete_succeeded_pod",
        startup_timeout_seconds=600,
        execution_timeout=timedelta(hours=8),
        deferrable=False,
    )


def build_dbt_dag(layer: str, *, full_rebuild: bool) -> DAG:
    """Build an isolated Silver or Gold publication."""
    if layer not in {"silver", "gold"}:
        raise ValueError("The dbt layer must be silver or gold")
    mode = "full_rebuild" if full_rebuild else "daily"
    with _new_dag(layer, "dbt_duckdb", mode, "ampere-dbt") as dag:
        build = _dbt_pod(layer, full_rebuild=full_rebuild)
        if full_rebuild:
            _initialize_layer(layer) >> build
        elif layer == "silver":
            build >> handoff("gold", GOLD_DAILY)
        else:
            choose = BranchPythonOperator(task_id="choose__downstream_compaction", python_callable=_choose_compaction)
            compact = _bronze_spark_task("compact__ampere_downstream")
            skip = EmptyOperator(task_id="skip__ampere_downstream_compaction")
            cutover = ShortCircuitOperator(
                task_id="check__curie_cutover",
                python_callable=cache_refresh_enabled,
                trigger_rule="none_failed_min_one_success",
            )
            build >> choose >> [compact, skip] >> cutover >> handoff("curie", CURIE_DAILY)
    return dag


def build_curie_dag() -> DAG:
    """Guard access to the shared cache and refresh the latest completed Gold."""
    with _new_dag("curie", "cache", "daily", "ampere-dbt") as dag:
        cutover = ShortCircuitOperator(task_id="check__curie_cutover", python_callable=cache_refresh_enabled)
        refresh = KubernetesPodOperator(
            task_id="refresh__curie_cache",
            name="ampere-curie-cache",
            image=release_image("ampere-dbt"),
            cmds=["python", "-c"],
            arguments=[REFRESH_COMMAND],
            env_vars={
                **PG_ENV,
                "AMPERE_INPUT_PUBLICATION_ID": INPUT_ID,
                "CURIE_API_BASE_URL": "{{ var.value.ampere_curie_api_base_url }}",
            },
            secrets=[*PG_SECRETS, Secret("env", "CURIE_API_ADMIN_KEY", "ampere-curie-api-admin", "admin-key")],
            container_resources=V1ResourceRequirements(
                requests={"cpu": "100m", "memory": "128Mi"},
                limits={"cpu": "1", "memory": "256Mi"},
            ),
            namespace=RAW_SETTINGS["namespace"],
            node_selector=NODE4,
            image_pull_secrets=[V1LocalObjectReference(name="ghcr-pull")],
            pool=RAW_POOL,
            get_logs=True,
            log_events_on_failure=True,
            startup_timeout_seconds=300,
            execution_timeout=timedelta(minutes=50),
            # A repeated POST can enqueue another refresh after a network timeout.
            retries=0,
            deferrable=False,
        )
        cutover >> refresh
    return dag
