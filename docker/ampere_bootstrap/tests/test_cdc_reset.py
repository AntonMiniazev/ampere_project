"""Exercise the CDC reset flow through fake Kafka and Strimzi clients."""

from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, call

import pytest
from sqlalchemy.engine import URL

from ampere_bootstrap.cdc_clients import KafkaAdmin
from ampere_bootstrap.cdc_reset import (
    BUSINESS_TOPICS,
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


@pytest.mark.parametrize("preserve_source", [False, True])
def test_only_ampere_topics_are_recreated_before_connector_restarts(monkeypatch, preserve_source):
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
    def slot_active(engine):
        assert kafka.end_offsets.called is preserve_source
        return True

    monkeypatch.setattr(CdcReset, "_slot_active", staticmethod(slot_active))

    snapshot_topics = BUSINESS_TOPICS if preserve_source else DIMENSION_TOPICS
    expected_offsets = {topic: 100 for topic in snapshot_topics}

    monkeypatch.setattr(
        CdcReset,
        "_expected_offsets",
        staticmethod(lambda engine, tables: expected_offsets),
    )

    kafka.end_offsets.return_value = expected_offsets
    kafka.start_offsets.return_value = dict.fromkeys(snapshot_topics, 0)

    CdcReset("broker", strimzi, kafka).finish(Engine(), preserve_source=preserve_source)

    assert events == ["drop slot", "reset offsets", "delete topics", "create topics", "running"]
    assert [call.args[0] for call in kafka.empty_topics.call_args_list] == (
        [TOPICS] if preserve_source else [TOPICS, FACT_TOPICS]
    )
    kafka.end_offsets.assert_called_once_with(snapshot_topics)


def test_snapshot_rejects_expired_offsets():
    kafka = Mock()
    strimzi = Mock()
    strimzi.get.return_value = {
        "status": {"connectorStatus": {"connector": {"state": "RUNNING"}, "tasks": [{"state": "RUNNING"}]}}
    }
    topic = FACT_TOPICS[0]
    kafka.end_offsets.return_value = {topic: 15}
    kafka.start_offsets.return_value = {topic: 4}
    with pytest.raises(ValueError, match="retention deleted"):
        CdcReset("broker", strimzi, kafka)._snapshot_available({topic: 15})


def test_create_topics_applies_retention_per_partition(tmp_path, monkeypatch):
    config = tmp_path / "kafka.json"
    config.write_text('{"security.protocol":"SSL"}', encoding="utf-8")
    admin = Mock()
    admin.create_topics.return_value = {}
    monkeypatch.setattr("ampere_bootstrap.cdc_clients.AdminClient", Mock(return_value=admin))
    KafkaAdmin("broker:9093", config, 10).create_topics(TOPICS)
    requests = admin.create_topics.call_args.args[0]
    assert all(request.num_partitions == 1 for request in requests)
    assert all(request.config["retention.ms"] == "604800000" for request in requests)
    assert [int(request.config["retention.bytes"]) // 1024**3 for request in requests] == [
        2, 16, 7, 4, 6, 1, 1, 1, 1, 1,
    ]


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
