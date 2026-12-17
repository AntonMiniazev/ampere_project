from datetime import datetime

from airflow.sdk import DAG
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from kubernetes.client import V1ResourceRequirements

from utils.ampere_airflow_shared_configs import (
    SOURCE_POD_DEFAULTS,
    SOURCE_TARGET_ENV,
    bootstrap_cdc_pod_config,
    pod_image_pull_secrets,
    pod_secrets,
)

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
    description="Reset the Ampere PostgreSQL source and its Kafka CDC topics.",
    tags=["layer:source", "system:postgres", "mode:init", "generation:v2"],
) as dag:
    reset_cdc_task = KubernetesPodOperator(
        task_id="run__source__reset_cdc",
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
