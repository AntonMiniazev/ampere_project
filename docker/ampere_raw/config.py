"""Load and validate immutable Raw settings from packaged YAML and explicit overrides."""

from dataclasses import dataclass
from importlib.resources import files
from pathlib import Path

import yaml


@dataclass(frozen=True, slots=True)
class RawConfig:
    topic_prefix: str
    catch_up_timeout_seconds: int

    def __post_init__(self) -> None:
        if not isinstance(self.topic_prefix, str) or not self.topic_prefix.strip():
            raise ValueError("topic_prefix must be a non-empty string")
        if type(self.catch_up_timeout_seconds) is not int or self.catch_up_timeout_seconds <= 0:
            raise ValueError("catch_up_timeout_seconds must be a positive integer")


def load_config(overlay: Path | None = None) -> RawConfig:
    defaults = files("ampere_raw.configs").joinpath("default.yaml")
    values = yaml.safe_load(defaults.read_text(encoding="utf-8"))
    if not isinstance(values, dict):
        raise ValueError("Expected a YAML mapping")
    if overlay is not None:
        overlay_values = yaml.safe_load(overlay.read_text(encoding="utf-8"))
        if not isinstance(overlay_values, dict):
            raise ValueError("Expected a YAML mapping for overlay")
        values.update(overlay_values)
    return RawConfig(**values)
