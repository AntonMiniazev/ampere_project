"""Resolve PostgreSQL settings and dataset identity for generator v2.

Local invocations take their target from YAML, while cluster invocations use
injected environment variables.
"""

from __future__ import annotations

from pathlib import Path
from typing import Self
from uuid import UUID

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy import URL, make_url
from sqlalchemy.exc import ArgumentError


class EnvSettings(BaseSettings):
    """Base settings for explicit dotenv and environment loading."""
    model_config = SettingsConfigDict(
        case_sensitive=True,
        extra="ignore",
        env_ignore_empty=True,
        frozen=True,
        hide_input_in_errors=True,
    )


class DatabaseSettings(EnvSettings):
    """Connection settings for the generator's PostgreSQL access.

    Attributes:
        host: Server hostname.
        port: Server port.
        database: Database name.
        user: Login role.
        password: Login password stored as a secret.
        schema_name: Schema containing source tables and the ledger.
        database_url: Optional PostgreSQL URL stored as a secret.
    """
    host: str | None = Field(None, validation_alias="PGHOST")
    port: int = Field(5432, ge=1, le=65535, validation_alias="PGPORT")
    database: str | None = Field(None, validation_alias="PGDATABASE")
    user: str | None = Field(None, validation_alias=AliasChoices("PGUSER", "pguser"))
    password: SecretStr | None = Field(None, validation_alias=AliasChoices("PGPASSWORD", "pgpass"))
    schema_name: str = Field(min_length=1, max_length=63, validation_alias="SCHEMA_INIT")
    database_url: SecretStr | None = Field(None, validation_alias="DATABASE_URL")

    @classmethod
    def from_target(cls, target: TargetSettings, env_file: Path | None = None) -> Self:
        """Combine local target coordinates with runtime credentials.

        Args:
            target: PostgreSQL destination loaded from generator YAML.
            env_file: Optional dotenv file supplying connection credentials.

        Returns:
            Settings for the selected target.

        Raises:
            ValueError: An explicit URL has query overrides or a different
                destination.
        """
        settings = cls(
            PGHOST=target.postgres_host,
            PGPORT=target.postgres_port,
            PGDATABASE=target.postgres_database,
            SCHEMA_INIT=target.postgres_schema,
            _env_file=env_file,
        )
        url = settings.sqlalchemy_url()
        if url.query:
            raise ValueError("PostgreSQL URL query parameters cannot override the configured target")
        if (url.host, url.port, url.database) != (
            target.postgres_host,
            target.postgres_port,
            target.postgres_database,
        ):
            raise ValueError("DATABASE_URL must specify the configured PostgreSQL host, port, and database")
        return settings

    @model_validator(mode="after")
    def validate_connection(self) -> Self:
        """Validate the selected PostgreSQL connection settings."""
        if self.database_url is not None:
            try:
                url = make_url(self.database_url.get_secret_value())
            except (ArgumentError, ValueError):
                raise ValueError("Invalid DATABASE_URL") from None

            if url.drivername != "postgresql+psycopg" or not url.database:
                raise ValueError("Expected a PostgreSQL psycopg database URL")
        else:
            password = self.password.get_secret_value() if self.password is not None else None
            if not (self.host and self.database and self.user and password):
                raise ValueError("Missing PostgreSQL connection settings")

        return self

    def sqlalchemy_url(self) -> URL:
        """Return the resolved SQLAlchemy URL with its credentials."""
        if self.database_url is not None:
            return make_url(self.database_url.get_secret_value())
        else:
            password = self.password.get_secret_value() if self.password is not None else None
            return URL.create(
                "postgresql+psycopg",
                username=self.user,
                password=password,
                host=self.host,
                port=self.port,
                database=self.database,
            )


class TargetSettings(BaseModel):
    """Non-secret PostgreSQL coordinates and dataset identity for local runs.

    Attributes:
        postgres_host: Server hostname.
        postgres_port: Server port.
        postgres_database: Database name.
        postgres_schema: Source and ledger schema.
        dataset_id: Registered generator dataset UUID.
        contract_version: Version of the source contract used by generation.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True, str_strip_whitespace=True)

    postgres_host: str = Field(min_length=1)
    postgres_port: int = Field(ge=1, le=65535)
    postgres_database: str = Field(min_length=1)
    postgres_schema: str = Field(min_length=1, max_length=63)
    dataset_id: UUID = Field(strict=False)
    contract_version: int = Field(gt=0)



class ClusterDatasetSettings(EnvSettings):
    """Dataset identity injected into a generator pod.

    Attributes:
        dataset_id: Registered dataset UUID.
        contract_version: Version of the source contract used by generation.
    """

    dataset_id: UUID = Field(validation_alias="AMPERE_DATASET_ID")
    contract_version: int = Field(gt=0, validation_alias="AMPERE_CONTRACT_VERSION")
