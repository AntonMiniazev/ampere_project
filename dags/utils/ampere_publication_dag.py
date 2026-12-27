"""Pass bounded publication references between Ampere v2 DAGs."""

import re
from hashlib import sha256

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

INPUT_ID = "{{ input_publication_id(dag_run.conf or {}) }}"
PUBLICATION_ID = "{{ publication_id(dag_run.dag_id, dag_run.run_id) }}"


def publication_id(dag_id: str, run_id: str) -> str:
    """Use a stable identifier across retries and repeated handoff attempts."""
    return sha256(f"{dag_id}/{run_id}".encode()).hexdigest()


def input_publication_id(conf: dict) -> str:
    """Validate user-provided publication IDs before rendering pod specs."""
    value = conf.get("input_publication_id")
    if value is None:
        return ""
    if not isinstance(value, str) or not re.fullmatch(r"[a-f0-9]{64}", value):
        raise ValueError("input_publication_id must be a published 64-character hexadecimal ID")
    return value


def handoff(layer: str, dag_id: str) -> TriggerDagRunOperator:
    """Submit one downstream run for each completed upstream publication."""
    return TriggerDagRunOperator(
        task_id=f"trigger__{layer}__daily",
        trigger_dag_id=dag_id,
        trigger_run_id=f"daily__{PUBLICATION_ID}",
        conf={"input_publication_id": PUBLICATION_ID},
        skip_when_already_exists=True,
        wait_for_completion=False,
    )
