"""Resolve Ampere v2 images from a shared release tag or a run override."""

from airflow.sdk import Param

RELEASE_TAG_VARIABLE = "ampere_pipeline_image_tag"
REGISTRY = "ghcr.io/antonminiazev"


def image_override_param(package: str, *, required: bool = False) -> Param:
    """Accept only a digest reference for the DAG's own GHCR package."""
    pattern = rf"^ghcr\.io/antonminiazev/{package}@sha256:[0-9a-f]{{64}}$"
    if required:
        return Param(type="string", pattern=pattern, description="Required GHCR candidate digest for this trial.")
    return Param(
        None,
        type=["null", "string"],
        pattern=pattern,
        description="Optional GHCR candidate digest for this run.",
    )


def release_image(package: str, *, override_param: str = "image_override") -> str:
    """Reference the shared version tag through Airflow's template context."""
    return (
        "{{ params." + override_param + " or ('" + REGISTRY + "/" + package
        + ":' ~ var.value." + RELEASE_TAG_VARIABLE + ") }}"
    )
