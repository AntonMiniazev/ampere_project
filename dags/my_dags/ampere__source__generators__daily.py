from datetime import datetime

from airflow import DAG
from airflow.sdk import Param
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from kubernetes.client import V1ResourceRequirements

from utils.ampere_airflow_shared_configs import (
    pod_secrets,
    pod_image_pull_secrets,
    SOURCE_POD_DEFAULTS,
    GENERATOR_IMAGE,
    GENERATOR_ENV,
)

from utils.ampere_v2_images import image_override_param
from utils.ampere_daily_sample import SAMPLE_COMMAND

DAG_ID = "ampere__source__generators__daily"
RUN_DATE = "{{ params.run_date or dag_run.run_after.strftime('%Y-%m-%d') }}"
DAILY_ENV = {
    **GENERATOR_ENV,
    # A task retry keeps the same run ID. Each new manual trigger gets its own batch.
    "AMPERE_MANUAL_RUN_ID": "{{ dag_run.run_id if dag_run.run_type == 'manual' else '' }}",
}

default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 1, 1),
    "retries": 0,
}

with DAG(
    dag_id=DAG_ID,
    default_args=default_args,
    schedule="15 4 * * *",
    catchup=False,
    max_active_runs=1,
    description=("Generate daily data for the Ampere source."),
    tags=["layer:source", "system:postgres", "mode:daily", "generation:v2"],
    params={
        "run_date": Param(
            None,
            type=["null", "string"],
            format="date",
            description="Defaults to the run date. A new manual run adds orders on the latest completed date.",
        ),
        "image_override": image_override_param("ampere-generator"),
    },
) as dag:
    # Generate daily data in PostgreSQL.
    generate_data = KubernetesPodOperator(
        task_id="run__source__generate_daily",
        name="ampere-source-generator-daily",
        image=GENERATOR_IMAGE,
        env_vars=DAILY_ENV.copy(),
        secrets=pod_secrets(DAG_ID),
        image_pull_secrets=pod_image_pull_secrets(DAG_ID),
        arguments=[
            "--target-from-env",
            "--run-date",
            RUN_DATE,
        ],
        container_resources=V1ResourceRequirements(
            requests={"cpu": "3", "memory": "4Gi"},
            limits={"cpu": "4", "memory": "6Gi"},
        ),
        **SOURCE_POD_DEFAULTS,
    )

    sample_order = KubernetesPodOperator(
        task_id="read__generation_cdc_sample",
        name="ampere-generation-cdc-sample",
        image=GENERATOR_IMAGE,
        cmds=["python", "-c"],
        arguments=[SAMPLE_COMMAND, RUN_DATE],
        env_vars=DAILY_ENV.copy(),
        secrets=pod_secrets(DAG_ID),
        image_pull_secrets=pod_image_pull_secrets(DAG_ID),
        do_xcom_push=True,
        container_resources=V1ResourceRequirements(
            requests={"cpu": "100m", "memory": "128Mi"},
            limits={"cpu": "500m", "memory": "512Mi"},
        ),
        **SOURCE_POD_DEFAULTS,
    )

    trigger_raw = TriggerDagRunOperator(
        task_id="trigger__raw__source_to_iceberg",
        trigger_dag_id="ampere__raw__source_to_iceberg",
        trigger_run_id="daily__{{ dag_run.run_id }}",
        conf={
            "intent": "daily_generation",
            "cdc_sample": "{{ ti.xcom_pull(task_ids='read__generation_cdc_sample') | tojson }}",
        },
        skip_when_already_exists=True,
        wait_for_completion=False,
    )

    generate_data >> sample_order >> trigger_raw
