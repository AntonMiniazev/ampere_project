"""Test bootstrap creation, reset, and rollback on disposable PostgreSQL.

Set AMPERE_BOOTSTRAP_TEST_DATABASE_URL to a disposable server. The test creates
and removes its own database and uses a second schema to check isolation.
"""

import os
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError
from sqlalchemy.schema import CreateSchema

from ampere_bootstrap.config import load_policy
from ampere_bootstrap.domain.seed import BootstrapConflict
from ampere_bootstrap.persistence.bootstrap import PostgresBootstrap


def test_postgres_bootstrap_protects_other_schemas_and_resets_atomically():
    """Exercise PostgreSQL constraints, reruns, and atomic rollback."""
    url = os.getenv("AMPERE_BOOTSTRAP_TEST_DATABASE_URL")
    if not url:
        pytest.skip("Set AMPERE_BOOTSTRAP_TEST_DATABASE_URL to a disposable PostgreSQL database")

    database = f"ampere_bootstrap_test_{uuid4().hex}"
    admin = create_engine(url, isolation_level="AUTOCOMMIT")
    engine = create_engine(make_url(url).set(database=database))
    schema = "test_v2_source"
    foreign = "source"
    policy = load_policy(overrides={"n_of_init_clients": 4, "n_delivery_resource": 5})
    bootstrap = PostgresBootstrap(engine)
    created = False
    try:
        with admin.connect() as connection:
            connection.exec_driver_sql(f"CREATE DATABASE {database}")
        created = True
        with engine.begin() as connection:
            connection.execute(CreateSchema(foreign))
            connection.exec_driver_sql(f"CREATE TABLE {foreign}.sentinel (id integer PRIMARY KEY)")
            connection.exec_driver_sql(f"INSERT INTO {foreign}.sentinel VALUES (1)")
            connection.execute(CreateSchema(schema))
            connection.exec_driver_sql(f"CREATE TABLE {schema}.local_note (id integer PRIMARY KEY)")
            connection.exec_driver_sql(f"INSERT INTO {schema}.local_note VALUES (2)")
            connection.exec_driver_sql(f"CREATE TABLE {schema}.clients (id integer)")
        with pytest.raises(BootstrapConflict, match="contains some Ampere tables"):
            bootstrap.run(schema, policy)

        assert bootstrap.run(schema, policy, reset=True).created
        assert not bootstrap.run(schema, policy).created
        changed = load_policy(overrides={"n_of_init_clients": 6, "n_delivery_resource": 5})
        assert not bootstrap.run(schema, changed).created

        with engine.begin() as connection:
            assert not inspect(connection).has_table("_ampere_bootstrap", schema=schema)
            pk = inspect(connection).get_pk_constraint("delivery_tracking", schema=schema)
            assert pk["constrained_columns"] == ["order_id"]
            connection.exec_driver_sql(f"CREATE VIEW {foreign}.client_view AS SELECT id FROM {schema}.clients")
        with pytest.raises(DBAPIError):
            bootstrap.run(schema, changed, reset=True)
        with engine.begin() as connection:
            assert connection.scalar(text(f"SELECT count(*) FROM {schema}.clients")) == 4
            connection.exec_driver_sql(f"DROP VIEW {foreign}.client_view")

        assert bootstrap.run(schema, changed, reset=True).created
        with engine.connect() as connection:
            assert not inspect(connection).has_table("_ampere_bootstrap", schema=schema)
            assert connection.scalar(text(f"SELECT count(*) FROM {schema}.clients")) == 6
            assert connection.scalar(text(f"SELECT count(*) FROM {foreign}.sentinel")) == 1
            assert connection.scalar(text(f"SELECT id FROM {schema}.local_note")) == 2
            assert connection.scalar(text(f"SELECT count(*) FROM {schema}.orders")) == 0
    finally:
        engine.dispose()
        try:
            if created:
                with admin.connect() as connection:
                    connection.exec_driver_sql(f"DROP DATABASE {database}")
        finally:
            admin.dispose()
