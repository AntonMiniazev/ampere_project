from datetime import date, timedelta
from decimal import Decimal
from unittest.mock import Mock

import pytest
from sqlalchemy import create_engine, func, select

from ampere_bootstrap.config import load_policy
from ampere_bootstrap.domain.seed import BootstrapResult
from ampere_bootstrap.main import main
from ampere_bootstrap.persistence.schema import build_schema
from ampere_bootstrap.seed.catalog import load_catalog
from ampere_bootstrap.seed.population import build_seed_rows
from ampere_bootstrap.settings import PolicyOverrides


@pytest.fixture
def bootstrap_config(tmp_path, monkeypatch):
    """Supply a bootstrap target with a schema chosen by the operator."""
    path = tmp_path / "bootstrap.yaml"
    path.write_text(
        "target:\n"
        "  postgres_host: localhost\n"
        "  postgres_port: 5432\n"
        "  postgres_database: seed_db\n"
        "  postgres_schema: test_source\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("DATABASE_URL", "postgresql+psycopg://seed_user:seed_password@localhost:5432/seed_db")
    monkeypatch.setenv("SCHEMA_INIT", "source")
    return ["--config", str(path)]


def test_yaml_defaults_and_environment_overrides(tmp_path, monkeypatch):
    """Apply YAML and environment overrides after the defaults."""
    policy_file = tmp_path / "policy.yaml"
    policy_file.write_text("n_of_init_clients: 7\nn_delivery_resource: 4\n", encoding="utf-8")
    for name in ("PROJECT_START_DATE", "N_OF_INIT_CLIENTS", "N_DELIVERY_RESOURCE", "AMPERE_BOOTSTRAP_SEED"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("N_OF_INIT_CLIENTS", "11")
    policy = load_policy(policy_file, PolicyOverrides().model_dump(exclude_none=True))
    assert (policy.n_of_init_clients, policy.n_delivery_resource, policy.project_start_date) == (
        11,
        4,
        date(2026, 1, 1),
    )


def test_seed_plan_is_repeatable_and_fits_the_schema():
    """Seed valid references and leave the business facts empty."""
    catalog = load_catalog()
    policy = load_policy(overrides={"n_of_init_clients": 12, "n_delivery_resource": 9})
    rows = build_seed_rows(policy, catalog)
    assert rows == build_seed_rows(policy, catalog)
    smaller = build_seed_rows(policy.model_copy(update={"n_of_init_clients": 1}), catalog)
    assert smaller["delivery_resource"] == rows["delivery_resource"]
    assert isinstance(rows["products"][0]["price"], Decimal)
    assert [(row["id"], row["order_status"]) for row in rows["order_statuses"]] == [
        (1, "Created"),
        (2, "Packing"),
        (3, "On delivery"),
        (4, "Delivered"),
    ]
    assert all(
        policy.project_start_date - timedelta(days=14) <= row["registration_date"] <= policy.project_start_date
        for row in rows["clients"]
    )
    assert len({(row["store_id"], row["product_id"]) for row in rows["assortment"]}) == len(rows["assortment"])

    metadata = build_schema(None)
    with create_engine("sqlite+pysqlite:///:memory:").begin() as conn:
        conn.exec_driver_sql("PRAGMA foreign_keys=ON")
        metadata.create_all(conn)
        for table in metadata.sorted_tables:
            if rows.get(table.name):
                conn.execute(table.insert(), rows[table.name])
            assert conn.scalar(select(func.count()).select_from(table)) == len(rows.get(table.name, []))

    assert tuple(metadata.tables["payments"].primary_key.columns.keys()) == ("order_id",)
    assert tuple(metadata.tables["delivery_tracking"].primary_key.columns.keys()) == ("order_id",)
    assert metadata.tables["orders"].c.delivery_type_id.nullable is False


def test_cli_check_validates_catalog_without_opening_connection(bootstrap_config, monkeypatch, capsys):
    """A dry check only needs settings and bundled resources."""
    monkeypatch.setenv("N_OF_INIT_CLIENTS", "2")
    monkeypatch.setenv("N_DELIVERY_RESOURCE", "3")

    def unexpected_connection(*args, **kwargs):
        pytest.fail("The bootstrap configuration check opened a database connection")

    monkeypatch.setattr("ampere_bootstrap.main.create_engine", unexpected_connection)
    assert main([*bootstrap_config, "--check"]) == 0
    assert "Validated seed_db.test_source" in capsys.readouterr().out


def test_cli_uses_packaged_target_or_cluster_variables(monkeypatch, capsys):
    """Resolve local and cluster bootstrap targets from separate sources."""
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("PGUSER", "test")
    monkeypatch.setenv("PGPASSWORD", "test")
    monkeypatch.setenv("PGHOST", "postgres-service")
    monkeypatch.setenv("PGPORT", "5432")
    monkeypatch.setenv("PGDATABASE", "cluster_db")
    monkeypatch.setenv("SCHEMA_INIT", "cluster_schema")
    monkeypatch.setenv("N_OF_INIT_CLIENTS", "2")
    monkeypatch.setenv("N_DELIVERY_RESOURCE", "3")

    assert main(["--check"]) == 0
    assert "Validated ampere_db.ampere_source" in capsys.readouterr().out
    assert main(["--check", "--target-from-env"]) == 0
    assert "Validated cluster_db.cluster_schema" in capsys.readouterr().out


@pytest.mark.parametrize("answer, confirmed", [("Y", True), ("N", False), ("", False)])
def test_cli_reset_requires_one_confirmation(bootstrap_config, monkeypatch, capsys, answer, confirmed):
    """Explain the target and consequences, then connect only after Y."""
    prompt = Mock(return_value=answer)
    make_engine = Mock()
    bootstrap = Mock()
    bootstrap.return_value.run.return_value = BootstrapResult("test_source", created=True)
    monkeypatch.setattr("builtins.input", prompt)
    monkeypatch.setattr("ampere_bootstrap.main.create_engine", make_engine)
    monkeypatch.setattr("ampere_bootstrap.main.PostgresBootstrap", bootstrap)

    assert main([*bootstrap_config, "--reset"]) == 0

    prompt.assert_called_once_with("Continue? [y/N] ")
    output = capsys.readouterr().out
    assert "seed_db.test_source on localhost:5432" in output
    assert "permanently removes" in output
    assert "seed_password" not in output
    if confirmed:
        make_engine.assert_called_once()
        assert bootstrap.return_value.run.call_args.args[0] == "test_source"
        assert bootstrap.return_value.run.call_args.kwargs == {"reset": True}
    else:
        make_engine.assert_not_called()
        assert "Reset cancelled." in output


@pytest.mark.parametrize("preserve_source", [False, True])
def test_in_cluster_cdc_reset_respects_source_scope(bootstrap_config, monkeypatch, preserve_source):
    """Confirm without stdin and run source bootstrap only for the full reset."""
    steps = []
    cdc = Mock()
    bootstrap = Mock()
    bootstrap.run.return_value = BootstrapResult("test_source", created=True)
    cdc.preflight.side_effect = lambda *args, **kwargs: steps.append("preflight")
    cdc.stop.side_effect = lambda: steps.append("stop")
    cdc.finish.side_effect = lambda *args, **kwargs: steps.append("finish")
    bootstrap.run.side_effect = lambda *args, **kwargs: (
        steps.append("bootstrap") or BootstrapResult("test_source", created=True)
    )
    monkeypatch.setenv("KUBERNETES_SERVICE_HOST", "192.0.2.1")
    monkeypatch.setattr("builtins.input", Mock(side_effect=AssertionError("unexpected prompt")))
    monkeypatch.setattr("ampere_bootstrap.main.create_engine", Mock())
    monkeypatch.setattr("ampere_bootstrap.main.KafkaAdmin", Mock())
    strimzi = Mock()
    monkeypatch.setattr("ampere_bootstrap.main.StrimziAdmin", Mock(return_value=strimzi))
    monkeypatch.setattr("ampere_bootstrap.main.CdcReset", Mock(return_value=cdc))
    monkeypatch.setattr("ampere_bootstrap.main.PostgresBootstrap", Mock(return_value=bootstrap))

    assert (
        main(
            [
                *bootstrap_config,
                *(["--reset-cdc-preserve-source"] if preserve_source else ["--reset", "--reset-cdc"]),
                "--confirm-reset",
                "--in-cluster",
                "--kafka-broker",
                "broker:9093",
                "--kafka-client-config",
                "/config/client.json",
            ]
        )
        == 0
    )
    assert steps == (["preflight", "stop", "finish"] if preserve_source else ["preflight", "stop", "bootstrap", "finish"])
    strimzi.close.assert_called_once()
    assert cdc.preflight.call_args.kwargs == {"preserve_source": preserve_source}
    assert cdc.finish.call_args.kwargs == {"preserve_source": preserve_source}
    if preserve_source:
        bootstrap.run.assert_not_called()
    else:
        assert bootstrap.run.call_args.kwargs["after_seed"].__name__ == "rebind_publication"
