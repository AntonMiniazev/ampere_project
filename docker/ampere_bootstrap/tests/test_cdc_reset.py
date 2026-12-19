"""Exercise the CDC reset flow through fake Kafka and Strimzi clients."""

from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, call

import pytest
from sqlalchemy.engine import URL

from ampere_bootstrap.cdc_reset import (
    CLUSTER,
    CONNECTOR,
    DIMENSION_TOPICS,
    FACT_TOPICS,
    PREFIX,
    SCHEMA,
    TABLES,
    TOPICS,
    CdcReset,
    rebind_publication,
)


def test_only_ampere_topics_are_recreated_before_connector_restarts(monkeypatch):
    events = []
    topics = {*TOPICS, "unrelated"}
    old_topics = set(topics)

    class Engine:
        @contextmanager
        def begin(self):
            class Connection:
                def execute(self, statement, params):
                    assert params == {"name": "ampere_source_cdc"}
                    events.append("drop slot")

            yield Connection()

    def delete_topics(names):
        assert set(names) == set(TOPICS)
        topics.difference_update(names)
        old_topics.difference_update(names)
        events.append("delete topics")

    def create_topics(names):
        assert set(names) == set(TOPICS)
        assert not old_topics.intersection(names)
        topics.update(names)
        events.append("create topics")

    def patch_connector(name, body):
        assert name == CONNECTOR
        if "metadata" in body:
            assert body == {"metadata": {"annotations": {"strimzi.io/connector-offsets": "reset"}}}
            events.append("reset offsets")
        else:
            assert body == {"spec": {"state": "running"}}
            assert topics == {*TOPICS, "unrelated"}
            assert old_topics == {"unrelated"}
            events.append("running")

    kafka = Mock()
    kafka.metadata.side_effect = lambda: SimpleNamespace(topics=dict.fromkeys(topics))
    kafka.delete_topics.side_effect = delete_topics
    kafka.create_topics.side_effect = create_topics
    kafka.empty_topics.side_effect = lambda names: set(names).issubset(topics)
    strimzi = Mock()
    strimzi.get.return_value = {"metadata": {}}
    strimzi.patch_connector.side_effect = patch_connector
    monkeypatch.setattr(CdcReset, "_running", lambda self: True)
    monkeypatch.setattr(CdcReset, "_slot_active", staticmethod(lambda engine: True))

    expected_offsets = {topic: 100 for topic in DIMENSION_TOPICS}

    monkeypatch.setattr(
        CdcReset,
        "_expected_dimension_offsets",
        staticmethod(lambda engine: expected_offsets),
    )

    kafka.end_offsets.return_value = expected_offsets

    CdcReset("broker", strimzi, kafka).finish(Engine())

    assert events == ["drop slot", "reset offsets", "delete topics", "create topics", "running"]
    assert [call.args[0] for call in kafka.empty_topics.call_args_list] == [
        TOPICS,
        FACT_TOPICS,
    ]

    kafka.end_offsets.assert_called_once_with(DIMENSION_TOPICS)


@pytest.mark.parametrize("broker", ["kafka.ampere.svc:9094", "kafka-api.local:19094"])
def test_preflight_reads_strimzi_kafka_listener_paths(broker):
    """Accept both status and advertised addresses from a Strimzi Kafka CR."""
    connector = {
        "metadata": {"labels": {"strimzi.io/cluster": f"{CLUSTER}-connect"}},
        "spec": {
            "config": {
                "database.dbname": "ampere_db",
                "publication.name": PREFIX,
                "slot.name": PREFIX,
                "topic.prefix": PREFIX,
                "publication.autocreate.mode": "disabled",
                "snapshot.mode": "initial",
                "table.include.list": ",".join(rf"{SCHEMA}\.{name}" for name in TABLES),
            }
        },
    }
    kafka_resource = {
        "spec": {
            "kafka": {
                "listeners": [
                    {
                        "port": 19094,
                        "configuration": {"brokers": [{"advertisedHost": "kafka-api.local", "advertisedPort": 19094}]},
                    }
                ]
            }
        },
        "status": {
            "listeners": [{"bootstrapServers": "kafka.ampere.svc:9094"}],
            "clusterId": "test-cluster",
        },
    }
    strimzi = Mock()
    strimzi.get.side_effect = [connector, kafka_resource]
    kafka = Mock()
    kafka.metadata.return_value = SimpleNamespace(cluster_id="test-cluster")
    engine = MagicMock()
    connection = engine.connect.return_value.__enter__.return_value
    connection.execute.side_effect = [
        Mock(**{"scalar_one_or_none.return_value": True}),
        Mock(**{"tuples.return_value": [(SCHEMA, name) for name in TABLES]}),
        Mock(**{"one_or_none.return_value": ("ampere_db", "pgoutput")}),
    ]

    CdcReset(broker, strimzi, kafka).preflight(engine, URL.create("postgresql+psycopg", database="ampere_db"), SCHEMA)

    assert connection.execute.call_count == 3


def test_rebind_publication_restores_cdc_configuration():
    conn = MagicMock()
    conn.dialect.identifier_preparer.quote_identifier.side_effect = lambda name: f'"{name}"'

    table_names = (
        "orders",
        "order_product",
        "order_status_history",
        "payments",
        "delivery_tracking",
        "products",
        "costing",
        "clients",
        "delivery_resource",
    )

    tables = ", ".join(f'"ampere_source"."{name}"' for name in table_names)

    rebind_publication(conn, "ampere_source")

    assert conn.exec_driver_sql.call_args_list == [
        call(f'GRANT SELECT ON TABLE {tables} TO "ampere_cdc"'),
        *[call(f'ALTER TABLE "ampere_source"."{name}" REPLICA IDENTITY FULL') for name in table_names],
        call(f'ALTER PUBLICATION "ampere_source_cdc" SET TABLE {tables}'),
    ]


def test_rebind_publication_rejects_invalid_schema():
    conn = MagicMock()

    with pytest.raises(ValueError, match="requires the ampere_source schema"):
        rebind_publication(conn, "public")

    conn.exec_driver_sql.assert_not_called()
