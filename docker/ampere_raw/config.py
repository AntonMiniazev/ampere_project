"""Load immutable Raw settings from packaged YAML and an optional partial overlay."""

import re
from dataclasses import dataclass, fields, replace
from importlib.resources import files
from pathlib import Path

import yaml


@dataclass(frozen=True, slots=True)
class SparkConfig:
    app_name: str
    timezone: str


@dataclass(frozen=True, slots=True)
class KafkaConfig:
    topic_prefix: str
    group_id_prefix: str
    starting_offsets: str
    fail_on_data_loss: bool
    max_offsets_per_trigger: int
    max_records_per_partition: int


@dataclass(frozen=True, slots=True)
class BackfillConfig:
    max_offsets_per_trigger: int
    max_records_per_partition: int


@dataclass(frozen=True, slots=True)
class RegistryConfig:
    timeout_seconds: int
    max_schema_ids: int


@dataclass(frozen=True, slots=True)
class PostgresConfig:
    schema: str
    fetch_size: int
    num_partitions: int


@dataclass(frozen=True, slots=True)
class IcebergConfig:
    catalog: str
    namespace: str


@dataclass(frozen=True, slots=True)
class StreamingConfig:
    query_name: str


@dataclass(frozen=True, slots=True)
class RawConfig:
    """Application settings shared by the driver and local exploration."""

    spark: SparkConfig
    kafka: KafkaConfig
    backfill: BackfillConfig
    registry: RegistryConfig
    postgresql: PostgresConfig
    iceberg: IcebergConfig
    streaming: StreamingConfig

    @property
    def source_prefix(self) -> str:
        """Use the same PostgreSQL schema for snapshots and Debezium topics."""
        return f"{self.kafka.topic_prefix}.{self.postgresql.schema}."

    def __post_init__(self) -> None:
        for section in fields(self):
            settings = getattr(self, section.name)
            for field in fields(settings):
                value = getattr(settings, field.name)
                if (
                    type(value) is not field.type
                    or (field.type is int and value < 1)
                    or (field.type is str and not value.strip())
                ):
                    raise ValueError(f"Invalid setting {section.name}.{field.name}")
        if not re.fullmatch(r"[A-Za-z0-9_.-]+", self.kafka.topic_prefix):
            raise ValueError("Invalid Kafka topic prefix")
        for identifier in (self.postgresql.schema, self.iceberg.catalog, self.iceberg.namespace):
            if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", identifier):
                raise ValueError(f"Invalid identifier {identifier!r}")
        if self.postgresql.num_partitions != 1:
            raise ValueError("A complete snapshot requires one JDBC partition per table")
        if self.spark.timezone != "UTC":
            raise ValueError("Raw timestamp conversion requires UTC")
        if self.kafka.starting_offsets != "earliest" or not self.kafka.fail_on_data_loss:
            raise ValueError("Raw requires earliest offsets and data loss detection")


def load_config(overlay: Path | None = None, *, profile: str = "daily") -> RawConfig:
    """Override individual settings and reject unknown sections or keys."""
    defaults = files("ampere_raw.configs").joinpath("default.yaml")
    values = yaml.safe_load(defaults.read_text(encoding="utf-8"))
    if overlay is not None:
        changes = yaml.safe_load(overlay.read_text(encoding="utf-8"))
        if not isinstance(changes, dict):
            raise ValueError("Expected a YAML mapping for overlay")
        for section, settings in changes.items():
            if section not in values or not isinstance(settings, dict):
                raise ValueError(f"Invalid configuration section {section!r}")
            if unknown := settings.keys() - values[section].keys():
                raise ValueError(f"Unknown settings in {section}: {unknown}")
            values[section].update(settings)
    config = RawConfig(**{field.name: field.type(**values[field.name]) for field in fields(RawConfig)})
    if profile == "daily":
        return config
    if profile != "backfill":
        raise ValueError(f"Invalid Raw profile: {profile}")
    return replace(
        config,
        kafka=replace(
            config.kafka,
            max_offsets_per_trigger=config.backfill.max_offsets_per_trigger,
            max_records_per_partition=config.backfill.max_records_per_partition,
        ),
    )
