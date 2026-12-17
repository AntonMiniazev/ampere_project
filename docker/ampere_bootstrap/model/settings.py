"""Resolve PostgreSQL connection settings and bootstrap policy overrides.

The local YAML supplies destination coordinates in local mode. Cluster runs
receive them from the process environment.
"""

from datetime import date
from importlib.resources import files
from pathlib import Path
from typing import Self

import yaml
from pydantic import AliasChoices, BaseModel, ConfigDict, Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy import URL, make_url
from sqlalchemy.exc import ArgumentError


class EnvSettings(BaseSettings):
    """Base settings for environment-backed bootstrap options."""

    model_config = SettingsConfigDict(
        case_sensitive=True, extra="ignore", env_ignore_empty=True, frozen=True, hide_input_in_errors=True
    )


class PostgresTarget(BaseModel):
    """PostgreSQL destination for local bootstrap runs.

    Attributes:
        postgres_host: Server hostname.
        postgres_port: Server port.
        postgres_database: Database name.
        postgres_schema: Schema to provision.
    """

    model_config = ConfigDict(extra="forbid", strict=True, str_strip_whitespace=True, hide_input_in_errors=True)

    postgres_host: str = Field(min_length=1)
    postgres_port: int = Field(ge=1, le=65535)
    postgres_database: str = Field(min_length=1)
    postgres_schema: str = Field(min_length=1, max_length=63)


def load_postgres_target(path: Path | None = None) -> PostgresTarget:
    """Load the PostgreSQL target for a local bootstrap run.

    Args:
        path: Optional YAML file containing a target block.

    Returns:
        Validated PostgreSQL destination.

    Raises:
        OSError: The requested configuration cannot be read.
        YAMLError: The configuration is invalid YAML.
        ValueError: The target mapping is missing or fails validation.
    """
    resource = path if path is not None else files("ampere_bootstrap.configs").joinpath("default.yaml")
    config = yaml.safe_load(resource.read_text(encoding="utf-8"))
    if not isinstance(config, dict) or "target" not in config:
        raise ValueError("Bootstrap configuration must contain a target mapping")
    return PostgresTarget.model_validate(config["target"])


class DatabaseSettings(EnvSettings):
    """Resolved PostgreSQL connection settings for bootstrap.

    Attributes:
        schema_name: Schema to provision.
        database_url: Optional PostgreSQL URL stored as a secret.
        host: Server hostname.
        port: Server port.
        database: Database name.
        user: Login role.
        password: Login password stored as a secret.
    """

    schema_name: str = Field(min_length=1, max_length=63, validation_alias="SCHEMA_INIT")
    database_url: SecretStr | None = Field(None, validation_alias="DATABASE_URL")
    host: str | None = Field(None, validation_alias="PGHOST")
    port: int = Field(5432, ge=1, le=65535, validation_alias="PGPORT")
    database: str | None = Field(None, validation_alias="PGDATABASE")
    user: str | None = Field(None, validation_alias=AliasChoices("PGUSER", "pguser"))
    password: SecretStr | None = Field(None, validation_alias=AliasChoices("PGPASSWORD", "pgpass"))

    @classmethod
    def from_target(cls, target: PostgresTarget) -> Self:
        """Combine a local target with runtime credentials.

        Args:
            target: PostgreSQL destination loaded from YAML.

        Returns:
            Connection settings using the supplied destination.

        Raises:
            ValueError: An explicit database URL points to a different
                destination.
        """
        settings = cls(
            PGHOST=target.postgres_host,
            PGPORT=target.postgres_port,
            PGDATABASE=target.postgres_database,
            SCHEMA_INIT=target.postgres_schema,
        )
        url = settings.sqlalchemy_url()
        if (url.host, url.port, url.database) != (target.postgres_host, target.postgres_port, target.postgres_database):
            raise ValueError("DATABASE_URL must specify the configured PostgreSQL host, port, and database")
        return settings

    @model_validator(mode="after")
    def check_connection(self) -> Self:
        """Return the settings after validating the PostgreSQL connection.

        Raises:
            ValueError: Credentials are missing or the connection URL is
                unsupported.
        """
        if self.database_url is None and not all((self.host, self.database, self.user, self.password)):
            raise ValueError("Supply DATABASE_URL or PGHOST, PGDATABASE, PGUSER and PGPASSWORD")
        url = self.sqlalchemy_url()
        if url.drivername != "postgresql+psycopg" or not url.host or not url.database or url.query:
            raise ValueError("Use a PostgreSQL psycopg URL with an explicit host and database and no query overrides")
        return self

    def sqlalchemy_url(self) -> URL:
        """Return the resolved SQLAlchemy URL with its credentials."""
        if self.database_url is not None:
            try:
                return make_url(self.database_url.get_secret_value())
            except ArgumentError, ValueError:
                raise ValueError("Invalid DATABASE_URL") from None
        return URL.create(
            "postgresql+psycopg",
            username=self.user,
            password=self.password.get_secret_value() if self.password else None,
            host=self.host,
            port=self.port,
            database=self.database,
        )


class PolicyOverrides(EnvSettings):
    """Optional seed policy overrides supplied through environment variables.

    Attributes:
        project_start_date: Override for the first business date.
        n_of_init_clients: Override for initial client count.
        n_delivery_resource: Override for initial courier count.
        root_seed: Override for the bootstrap seed.
    """

    project_start_date: date | None = Field(None, validation_alias="PROJECT_START_DATE")
    n_of_init_clients: int | None = Field(None, validation_alias="N_OF_INIT_CLIENTS")
    n_delivery_resource: int | None = Field(None, validation_alias="N_DELIVERY_RESOURCE")
    root_seed: int | None = Field(None, validation_alias="AMPERE_BOOTSTRAP_SEED")
