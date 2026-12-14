from datetime import datetime

from airflow import DAG
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from kubernetes.client import V1ResourceRequirements

from utils.ampere_airflow_shared_configs import (
    pod_secrets,
    pod_image_pull_secrets,
    BOOTSTRAP_IMAGE,
    SOURCE_TARGET_ENV,
    SOURCE_POD_DEFAULTS,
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
    description=("Create and seed the Ampere source tables in PostgreSQL."),
    tags=["layer:source", "system:postgres", "mode:init", "generation:v2"],
) as dag:
    init_data_task = KubernetesPodOperator(
        task_id="run__source__init",
        name="ampere-source-bootstrap",
        startup_timeout_seconds=240,
        image=BOOTSTRAP_IMAGE,
        image_pull_policy="IfNotPresent",
        arguments=["--target-from-env"],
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

    init_data_task
