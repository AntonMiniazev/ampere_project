from pathlib import Path

import yaml
from airflow.providers.cncf.kubernetes.secret import Secret
from kubernetes.client import V1LocalObjectReference

profiles_path = Path(__file__).with_name("ampere_airflow_secret_profiles.yaml")
SECRET_CONTRACT = yaml.safe_load(profiles_path.read_text(encoding="utf-8"))

BOOTSTRAP_IMAGE = "{{ var.value.ampere_bootstrap_image }}"
SOURCE_TARGET_ENV = {
    "PGHOST": "{{ var.value.ampere_source_pg_host }}",
    "PGPORT": "{{ var.value.ampere_source_pg_port }}",
    "PGDATABASE": "{{ var.value.ampere_source_pg_database }}",
    "SCHEMA_INIT": "{{ var.value.ampere_source_schema }}",
}
SOURCE_POD_DEFAULTS = {
    "namespace": "ampere",
    "node_selector": {"kubernetes.io/hostname": "ampere-k8s-node4"},
    "get_logs": True,
}

GENERATOR_IMAGE = "{{ var.value.ampere_generator_image }}"
GENERATOR_ENV = {
    **SOURCE_TARGET_ENV,
    "AMPERE_DATASET_ID": "{{ var.value.ampere_source_dataset_id }}",
    "AMPERE_CONTRACT_VERSION": "{{ var.value.ampere_source_contract_version }}",
}


def pod_secrets(dag_id: str) -> list[Secret]:
    dag = SECRET_CONTRACT["source_dags"][dag_id]
    return [
        Secret(
            deploy_type="env",
            deploy_target=env_name,
            secret=ref["secret_name"],
            key=ref["secret_key"],
        )
        for profile in dag["profiles"]
        for env_name, ref in SECRET_CONTRACT["profiles"][profile]["env"].items()
    ]


def pod_image_pull_secrets(dag_id: str) -> list[V1LocalObjectReference]:
    dag = SECRET_CONTRACT["source_dags"][dag_id]
    return [V1LocalObjectReference(name=name) for name in dag["image_pull_secrets"]]
