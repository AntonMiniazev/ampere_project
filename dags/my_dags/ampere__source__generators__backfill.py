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

DAG_ID = "ampere__source__generators__backfill"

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
    description=("Generate backfill data for the Ampere source."),
    tags=["layer:source", "system:postgres", "mode:backfill", "generation:v2"],
    params={
        "image_override": image_override_param("ampere-generator"),
        "start_date": Param(type="string", format="date"),
        "end_date": Param(type="string", format="date"),
    },
) as dag:
    # Generate backfill data in PostgreSQL.
    generate_data = KubernetesPodOperator(
        task_id="run__source__generate_backfill",
        name="ampere-source-generator-backfill",
        image=GENERATOR_IMAGE,
        env_vars=GENERATOR_ENV.copy(),
        secrets=pod_secrets(DAG_ID),
        image_pull_secrets=pod_image_pull_secrets(DAG_ID),
        arguments=[
            "--target-from-env",
            "--start-date",
            "{{ params.start_date }}",
            "--end-date",
            "{{ params.end_date }}",
        ],
        container_resources=V1ResourceRequirements(
            requests={"cpu": "3", "memory": "4Gi"},
            limits={"cpu": "4", "memory": "6Gi"},
        ),
        **SOURCE_POD_DEFAULTS,
    )

    generate_data
