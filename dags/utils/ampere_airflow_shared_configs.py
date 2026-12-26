from pathlib import Path

import yaml
from airflow.providers.cncf.kubernetes.secret import Secret
from kubernetes.client import (
    V1LocalObjectReference,
    V1ResourceRequirements,
    V1SecretVolumeSource,
    V1Volume,
    V1VolumeMount,
)

from utils.ampere_v2_images import release_image

profiles_path = Path(__file__).with_name("ampere_airflow_secret_profiles.yaml")
SECRET_CONTRACT = yaml.safe_load(profiles_path.read_text(encoding="utf-8"))

BOOTSTRAP_IMAGE = release_image("ampere-bootstrap")
CDC_ADMIN_BROKER = (
    "{{ var.value.get('ampere_cdc_admin_broker', '') | trim or 'ampere-cdc-kafka-bootstrap.ampere.svc:9093' }}"
)
CDC_ADMIN_DIR = "/var/run/ampere-cdc-admin"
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

GENERATOR_IMAGE = release_image("ampere-generator")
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


def bootstrap_cdc_pod_config(*, preserve_source: bool = False) -> dict:
    """Return the image, arguments and admin identity for the CDC reset pod."""
    return {
        "image": BOOTSTRAP_IMAGE,
        "arguments": [
            "--target-from-env",
            *(["--reset-cdc-preserve-source"] if preserve_source else ["--reset", "--reset-cdc"]),
            "--confirm-reset",
            "--in-cluster",
            "--kafka-broker",
            CDC_ADMIN_BROKER,
            "--kafka-client-config",
            f"{CDC_ADMIN_DIR}/client.json",
        ],
        "service_account_name": "ampere-bootstrap-cdc-reset",
        "labels": {"ampere.io/cdc-admin": "bootstrap"},
        "volumes": [
            V1Volume(
                name="cdc-admin",
                secret=V1SecretVolumeSource(secret_name="ampere-bootstrap-cdc-admin", default_mode=0o440),
            ),
        ],
        "volume_mounts": [V1VolumeMount(name="cdc-admin", mount_path=CDC_ADMIN_DIR, read_only=True)],
    }


def iceberg_admin_pod_config(*, reset_raw: bool) -> dict:
    """Use the bootstrap image with Lakekeeper auth and task-specific storage access."""
    from utils.ampere_raw_dag import RAW_SETTINGS

    env = {key.upper(): RAW_SETTINGS[key] for key in ("lakekeeper_uri", "lakekeeper_oauth_uri", "lakekeeper_scope")}
    secrets = [
        Secret("env", "LAKEKEEPER_CLIENT_ID", RAW_SETTINGS["lakekeeper_secret"], "client-id"),
        Secret("env", "LAKEKEEPER_CLIENT_SECRET", RAW_SETTINGS["lakekeeper_secret"], "client-secret"),
    ]
    if reset_raw:
        env["MINIO_ENDPOINT"] = RAW_SETTINGS["minio_endpoint"]
        secrets.extend(
            [
                Secret("env", "AWS_ACCESS_KEY_ID", RAW_SETTINGS["minio_secret"], "MINIO_ACCESS_KEY"),
                Secret("env", "AWS_SECRET_ACCESS_KEY", RAW_SETTINGS["minio_secret"], "MINIO_SECRET_KEY"),
            ]
        )
    else:
        for layer in ("raw", "bronze", "silver", "gold"):
            key = f"iceberg_{layer}_warehouse"
            env[key.upper()] = "{{ var.value.get('" + key + "', '" + layer + "') }}"
    return {
        **SOURCE_POD_DEFAULTS,
        "image": BOOTSTRAP_IMAGE if reset_raw else "{{ var.value.ampere_bootstrap_image }}",
        "image_pull_secrets": [V1LocalObjectReference(name="ghcr-pull")],
        "image_pull_policy": "IfNotPresent",
        "cmds": ["python", "-m", "ampere_bootstrap.raw_reset" if reset_raw else "ampere_bootstrap.iceberg"],
        "arguments": ["--confirm-reset-ampere-raw"] if reset_raw else [],
        "env_vars": env,
        "secrets": secrets,
        "container_resources": V1ResourceRequirements(
            requests={"cpu": "200m", "memory": "256Mi"}, limits={"cpu": "1", "memory": "512Mi"}
        ),
        "deferrable": False,
        "is_delete_operator_pod": True,
    }
