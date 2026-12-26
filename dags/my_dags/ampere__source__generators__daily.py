from datetime import datetime

from airflow import DAG
from airflow.sdk import Param
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from kubernetes.client import V1ResourceRequirements

from utils.ampere_airflow_shared_configs import (
    pod_secrets,
    pod_image_pull_secrets,
    SOURCE_POD_DEFAULTS,
    GENERATOR_IMAGE,
    GENERATOR_ENV,
)

from utils.ampere_v2_images import image_override_param

DAG_ID = "ampere__source__generators__daily"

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
    description=("Generate daily data for the Ampere source."),
    tags=["layer:source", "system:postgres", "mode:daily", "generation:v2"],
    params={
        "run_date": Param(type="string", format="date"),
        "image_override": image_override_param("ampere-generator"),
    },
) as dag:
    # Generate daily data in PostgreSQL.
    generate_data = KubernetesPodOperator(
        task_id="run__source__generate_daily",
        name="ampere-source-generator-daily",
        image=GENERATOR_IMAGE,
        env_vars=GENERATOR_ENV.copy(),
        secrets=pod_secrets(DAG_ID),
        image_pull_secrets=pod_image_pull_secrets(DAG_ID),
        arguments=["--target-from-env", "--run-date", "{{ params.run_date }}"],
        container_resources=V1ResourceRequirements(
            requests={"cpu": "3", "memory": "4Gi"},
            limits={"cpu": "4", "memory": "6Gi"},
        ),
        **SOURCE_POD_DEFAULTS,
    )

    generate_data
