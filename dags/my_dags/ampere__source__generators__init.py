from datetime import datetime

from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.sdk import DAG, Param, Variable, task
from kubernetes.client import V1ResourceRequirements

from utils.ampere_airflow_shared_configs import (
    SOURCE_POD_DEFAULTS,
    SOURCE_TARGET_ENV,
    bootstrap_cdc_pod_config,
    iceberg_admin_pod_config,
    pod_image_pull_secrets,
    pod_secrets,
)
from utils.ampere_raw_dag import RAW_POOL

DAG_ID = "ampere__source__generators__init"

default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 1, 1),
    "retries": 0,
}

with DAG(
    dag_id=DAG_ID,
    default_args=default_args,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    description="Reset Raw alone or reset PostgreSQL, Kafka CDC and Raw together.",
    params={
        "reset_scope": Param(
            type="string",
            enum=["ampere_raw", "source_and_ampere_raw"],
            description="Both options purge Raw tables and checkpoints. The combined reset also replaces source and CDC.",
        )
    },
    tags=["layer:source", "system:postgres", "mode:init", "generation:v2"],
) as dag:

    @task.branch
    def choose_reset(**context):
        """Require an explicit selection before any destructive action."""
        if not Variable.get("ampere_bootstrap_image"):
            raise ValueError("Configure the bootstrap image before starting bootstrap")
        scope = context["params"]["reset_scope"]
        return {"ampere_raw": "reset__ampere_raw", "source_and_ampere_raw": "run__source__reset_cdc"}[scope]

    reset_cdc_task = KubernetesPodOperator(
        task_id="run__source__reset_cdc",
        name="ampere-source-bootstrap-cdc-reset",
        pool=RAW_POOL,
        deferrable=False,
        startup_timeout_seconds=240,
        image_pull_policy="IfNotPresent",
        image_pull_secrets=pod_image_pull_secrets(DAG_ID),
        secrets=pod_secrets(DAG_ID),
        env_vars=SOURCE_TARGET_ENV.copy(),
        container_resources=V1ResourceRequirements(
            requests={"cpu": "1", "memory": "2Gi"},
            limits={"cpu": "2", "memory": "4Gi"},
        ),
        is_delete_operator_pod=True,
        **SOURCE_POD_DEFAULTS,
        **bootstrap_cdc_pod_config(),
    )

    reset_raw = KubernetesPodOperator(
        task_id="reset__ampere_raw",
        name="ampere-raw-reset",
        pool=RAW_POOL,
        trigger_rule="none_failed_min_one_success",
        startup_timeout_seconds=240,
        **iceberg_admin_pod_config(reset_raw=True),
    )
    choose_reset() >> [reset_cdc_task, reset_raw]
    reset_cdc_task >> reset_raw
