from datetime import datetime

from airflow.exceptions import AirflowFailException
from airflow.sdk import DAG, Param, Variable, task
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from kubernetes.client import V1ResourceRequirements

from utils.ampere_airflow_shared_configs import (
    bootstrap_cdc_pod_config,
    pod_secrets,
    pod_image_pull_secrets,
    BOOTSTRAP_IMAGE,
    CDC_ADMIN_BROKER_KEY,
    CDC_RESET_IMAGE_KEY,
    SOURCE_TARGET_ENV,
    SOURCE_POD_DEFAULTS,
)

POSTGRES_TASK_ID = "run__source__init"
CDC_TASK_ID = "run__source__reset_cdc"


@task.branch(task_id="choose__source__init_mode")
def choose_init_mode(mode: str) -> str:
    """Select the pod profile for the requested bootstrap mode."""
    if mode == "reset_postgres":
        return POSTGRES_TASK_ID

    missing = [key for key in (CDC_RESET_IMAGE_KEY, CDC_ADMIN_BROKER_KEY) if not Variable.get(key, default="").strip()]
    if missing:
        raise AirflowFailException(
            "CDC reset is not configured. Set Airflow Variables "
            + ", ".join(missing)
            + " using the published CDC reset image and the approved Kafka admin listener."
        )
    return CDC_TASK_ID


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
    description="Reset the Ampere source schema, optionally including its Kafka topics.",
    params={
        "mode": Param(
            type="string",
            enum=["reset_postgres", "reset_postgres_and_kafka"],
            description="Choose whether to reset the Ampere source schema only or also reset its Kafka topics.",
        ),
    },
    tags=["layer:source", "system:postgres", "mode:init", "generation:v2"],
) as dag:
    init_data_task = KubernetesPodOperator(
        task_id=POSTGRES_TASK_ID,
        name="ampere-source-bootstrap",
        startup_timeout_seconds=240,
        image=BOOTSTRAP_IMAGE,
        image_pull_policy="IfNotPresent",
        arguments=["--target-from-env", "--reset", "--confirm-reset"],
        image_pull_secrets=pod_image_pull_secrets(DAG_ID),
        secrets=pod_secrets(DAG_ID),
        env_vars=SOURCE_TARGET_ENV.copy(),
        container_resources=V1ResourceRequirements(
            requests={"cpu": "1", "memory": "2Gi"},
            limits={"cpu": "2", "memory": "4Gi"},
        ),
        is_delete_operator_pod=True,
        **SOURCE_POD_DEFAULTS,
    )

    reset_cdc_task = KubernetesPodOperator(
        task_id=CDC_TASK_ID,
        name="ampere-source-bootstrap-cdc-reset",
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

    choose_init_mode("{{ params.mode }}") >> [init_data_task, reset_cdc_task]
