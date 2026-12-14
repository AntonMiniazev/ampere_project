import subprocess
import sys
from contextlib import nullcontext
from datetime import date
from unittest.mock import Mock

import pytest
import yaml
from pydantic import ValidationError

from ampere_generator.config import load_runtime_policy
from ampere_generator.domain.models import RunSpec, Store
from ampere_generator.main import main
from ampere_generator.settings import DatabaseSettings


@pytest.fixture
def clean_database_env(monkeypatch):
    """Clear inherited database variables for the current test."""
    names = (
        "PGHOST",
        "PGPORT",
        "PGDATABASE",
        "PGUSER",
        "pguser",
        "PGPASSWORD",
        "pgpass",
        "SCHEMA_INIT",
        "DATABASE_URL",
    )
    for name in names:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("SCHEMA_INIT", "fixture_schema")


def test_database_settings_builds_url_from_discrete_fields(clean_database_env, monkeypatch):
    """Build the PostgreSQL URL from separate connection fields."""
    monkeypatch.setenv("PGHOST", "example.invalid")
    monkeypatch.setenv("PGPORT", "5544")
    monkeypatch.setenv("PGDATABASE", "example_db")
    monkeypatch.setenv("PGUSER", "demo")
    monkeypatch.setenv("PGPASSWORD", "fake@:/")
    monkeypatch.setenv("SCHEMA_INIT", "ampere_source")

    settings = DatabaseSettings(_env_file=None)
    url = settings.sqlalchemy_url()

    assert settings.schema_name == "ampere_source"
    assert url.drivername == "postgresql+psycopg"
    assert url.host == "example.invalid"
    assert url.port == 5544
    assert url.database == "example_db"
    assert url.username == "demo"
    assert url.password == "fake@:/"


def test_database_settings_accepts_legacy_credentials(clean_database_env, monkeypatch):
    """Legacy environment variables supply the PostgreSQL credentials."""
    monkeypatch.setenv("pguser", "legacy_user")
    monkeypatch.setenv("pgpass", "legacy_password")
    monkeypatch.setenv("PGHOST", "postgres-service")
    monkeypatch.setenv("PGDATABASE", "legacy_database")

    settings = DatabaseSettings(_env_file=None)
    url = settings.sqlalchemy_url()

    assert url.username == "legacy_user"
    assert url.password == "legacy_password"
    assert url.database == "legacy_database"


def test_database_settings_prefers_explicit_url(clean_database_env, monkeypatch):
    """Prefer the explicit URL over individual connection fields."""
    monkeypatch.setenv("DATABASE_URL", "postgresql+psycopg://demo:fake@example.invalid:5544/example_db")
    monkeypatch.setenv("PGHOST", "ignored.invalid")
    monkeypatch.setenv("PGDATABASE", "ignored_db")

    settings = DatabaseSettings(_env_file=None)
    url = settings.sqlalchemy_url()

    assert url.host == "example.invalid"
    assert url.database == "example_db"
    assert url.username == "demo"


def test_database_settings_rejects_missing_password(clean_database_env, monkeypatch):
    """Discrete PostgreSQL settings require a password."""
    monkeypatch.setenv("PGUSER", "demo")
    monkeypatch.setenv("PGDATABASE", "demo_db")

    with pytest.raises(ValidationError, match="Missing PostgreSQL connection settings"):
        DatabaseSettings(_env_file=None)


def test_database_settings_rejects_out_of_range_port(clean_database_env, monkeypatch):
    """Reject a PostgreSQL port above 65535."""
    monkeypatch.setenv("PGUSER", "valid_user")
    monkeypatch.setenv("PGPASSWORD", "valid_pass")
    monkeypatch.setenv("PGPORT", "65536")

    with pytest.raises(ValidationError) as error:
        DatabaseSettings(_env_file=None)

    issue = error.value.errors()[0]
    assert issue["loc"] == ("PGPORT",)
    assert issue["type"] == "less_than_equal"


def test_database_settings_rejects_unsupported_url_driver(clean_database_env, monkeypatch):
    """An explicit database URL must use the PostgreSQL psycopg driver."""
    monkeypatch.setenv("DATABASE_URL", "sqlite:///example.db")

    with pytest.raises(ValidationError, match="Expected a PostgreSQL psycopg database URL"):
        DatabaseSettings(_env_file=None)


def test_database_settings_requires_database_name(clean_database_env, monkeypatch):
    """Discrete PostgreSQL settings require an explicit database name."""
    monkeypatch.setenv("PGUSER", "demo")
    monkeypatch.setenv("PGPASSWORD", "fake")

    with pytest.raises(ValidationError, match="Missing PostgreSQL connection settings"):
        DatabaseSettings(_env_file=None)


@pytest.fixture
def target_env(clean_database_env, monkeypatch):
    """Supply test credentials through the environment."""
    monkeypatch.setenv("PGUSER", "test-user")
    monkeypatch.setenv("PGPASSWORD", "test-password")


def test_packaged_target_uses_v2_destination():
    """The packaged configuration points at the v2 destination."""
    target = load_runtime_policy().target

    assert (target.postgres_database, target.postgres_schema) == ("ampere_db", "ampere_source")


def test_check_target_uses_explicit_dotenv(clean_database_env, tmp_path, capsys):
    """Read credentials from dotenv and the target from YAML."""
    dotenv_path = tmp_path / ".env"
    dotenv_path.write_text(
        "PGUSER=test-user\nPGPASSWORD=test-password\n",
        encoding="utf-8",
    )

    assert main(["--check-target", "--env-file", str(dotenv_path)]) == 0
    assert "ampere_db.ampere_source" in capsys.readouterr().out


def test_list_stores_uses_configured_target(target_env, tmp_path, monkeypatch, capsys):
    """Keep the configured YAML target when the environment differs."""
    monkeypatch.setenv("PGHOST", "ignored.invalid")
    monkeypatch.setenv("PGDATABASE", "ignored_db")
    monkeypatch.setenv("SCHEMA_INIT", "source")
    config_path = tmp_path / "generator.yaml"
    config_path.write_text(
        yaml.safe_dump({
            "target": {
                "postgres_host": "test-db.invalid",
                "postgres_database": "test_db",
                "postgres_schema": "test_schema",
            }
        }),
        encoding="utf-8",
    )

    assert main(["--check-target", "--config", str(config_path)]) == 0
    assert "test_db.test_schema" in capsys.readouterr().out

    read_stores_mock = Mock(return_value=[Store(id=42, name="South", city="Pecs", zone_ids=(101, 103))])
    monkeypatch.setattr("ampere_generator.main.read_stores", read_stores_mock)

    assert main(["--list-stores", "--config", str(config_path)]) == 0
    database = read_stores_mock.call_args.args[0]
    assert (database.host, database.database, database.schema_name) == ("test-db.invalid", "test_db", "test_schema")
    assert capsys.readouterr().out.splitlines() == [
        "Loaded 1 stores",
        "42: South (Pecs) — zones: 101, 103",
    ]


@pytest.mark.parametrize(
    ("suffix", "error_message"),
    [
        (":5432/other_db", "DATABASE_URL must specify the configured PostgreSQL host, port, and database"),
        ("/ampere_db", "DATABASE_URL must specify the configured PostgreSQL host, port, and database"),
        (":5432/ampere_db?host=other.invalid", "PostgreSQL URL query parameters cannot override the configured target"),
    ],
)
def test_main_rejects_url_redirection(target_env, monkeypatch, capsys, suffix, error_message):
    """Prevent a credential URL from redirecting a PostgreSQL read."""
    monkeypatch.setenv("DATABASE_URL", "postgresql+psycopg://demo:fake@postgres.local" + suffix)
    read_stores_mock = Mock()
    monkeypatch.setattr("ampere_generator.main.read_stores", read_stores_mock)

    with pytest.raises(SystemExit) as error:
        main(["--list-stores"])

    assert error.value.code == 2
    assert error_message in capsys.readouterr().err
    read_stores_mock.assert_not_called()


def test_main_rejects_missing_explicit_dotenv(target_env, tmp_path, capsys):
    """Reject a missing dotenv file even with valid environment settings."""
    with pytest.raises(SystemExit) as error:
        main(["--check-target", "--env-file", str(tmp_path / "missing.env")])

    assert error.value.code == 2
    assert "the requested dotenv file does not exist" in capsys.readouterr().err


def test_main_rejects_invalid_target_yaml(tmp_path, capsys):
    """Malformed configuration produces a command-line error."""
    path = tmp_path / "generator.yaml"
    path.write_text("target: [", encoding="utf-8")

    with pytest.raises(SystemExit) as error:
        main(["--check-target", "--config", str(path)])

    assert error.value.code == 2
    assert "could not load valid generator configuration" in capsys.readouterr().err


def test_main_hides_invalid_runtime_settings(target_env, monkeypatch, capsys):
    """The settings error does not echo a secret from a malformed URL."""
    fake_secret = "fake-private-value"
    monkeypatch.setenv("DATABASE_URL", f"invalid {fake_secret}")

    with pytest.raises(SystemExit) as error:
        main(["--check-target"])

    stderr = capsys.readouterr().err
    assert error.value.code == 2
    assert "invalid PostgreSQL or dataset settings" in stderr
    assert fake_secret not in stderr


@pytest.mark.parametrize(
    ("args", "is_range"),
    [
        (["--run-date", "2026-01-04", "--generation-request-id", "extra-1"], False),
        (["--start-date", "2026-01-04", "--end-date", "2026-01-04"], True),
    ],
)
def test_generation_dispatches_by_action(target_env, monkeypatch, args, is_range):
    """Use backfill for a one-day range and share policy across runners."""
    day = date(2026, 1, 4)
    batch = Mock(business_date=day, batch_id="test-batch", scenario_seed=42)
    engine = object()
    daily = Mock(return_value=batch)
    backfill = Mock(return_value=(batch,))
    monkeypatch.setattr("ampere_generator.main.managed_engine", lambda _: nullcontext(engine))
    monkeypatch.setattr("ampere_generator.main.run_daily", daily)
    monkeypatch.setattr("ampere_generator.main.run_backfill", backfill)

    assert main([*args, "--seed", "42"]) == 0

    called, unused = (backfill, daily) if is_range else (daily, backfill)
    called.assert_called_once()
    unused.assert_not_called()
    assert called.call_args.args[0] is engine
    assert called.call_args.kwargs["policy_fingerprint"] == load_runtime_policy().fingerprint()
    if is_range:
        assert called.call_args.args[3] == RunSpec(day, day, seed=42)
    else:
        assert called.call_args.args[3] == day
        assert called.call_args.kwargs["root_seed"] == 42
        assert called.call_args.kwargs["request_id"] == "extra-1"


def test_cluster_generation_uses_injected_target_and_dataset(target_env, monkeypatch):
    """Require the injected destination when running in cluster mode."""
    env = {
        "PGHOST": "postgres-service",
        "PGPORT": "5544",
        "PGDATABASE": "cluster_db",
        "SCHEMA_INIT": "cluster_schema",
        "AMPERE_DATASET_ID": "c496be39-a33f-4bce-a83f-f8ba8d6eba45",
        "AMPERE_CONTRACT_VERSION": "101",
    }
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    generate = Mock()
    monkeypatch.setattr("ampere_generator.main.run_generation", generate)
    argv = ["--target-from-env", "--run-date", "2026-01-04"]

    assert main(argv) == 0
    database, *_ = generate.call_args.args
    assert (database.host, database.port, database.database, database.schema_name) == (
        "postgres-service", 5544, "cluster_db", "cluster_schema"
    )
    assert str(generate.call_args.kwargs["dataset_id"]) == env["AMPERE_DATASET_ID"]
    assert generate.call_args.kwargs["contract_version"] == 101

    generate.reset_mock()
    monkeypatch.delenv("AMPERE_DATASET_ID")
    with pytest.raises(SystemExit) as error:
        main(argv)
    assert error.value.code == 2
    generate.assert_not_called()


def test_incomplete_range_does_not_build_write_adapters(monkeypatch):
    """An incomplete range exits before creating the PostgreSQL engine."""
    engine = Mock()
    monkeypatch.setattr("ampere_generator.main.managed_engine", engine)

    with pytest.raises(SystemExit) as error:
        main(["--start-date", "2026-01-04"])

    assert error.value.code == 2
    engine.assert_not_called()


def test_package_entry_point_shows_help():
    """The package entry point exposes help without loading runtime settings."""
    result = subprocess.run(
        [sys.executable, "-m", "ampere_generator", "--help"],
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert "--check-target" in result.stdout
