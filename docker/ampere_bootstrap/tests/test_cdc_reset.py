"""Exercise the CDC reset flow through fake Kafka and Strimzi clients."""

from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import Mock

from ampere_bootstrap.cdc_reset import CONNECTOR, TOPICS, CdcReset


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

    CdcReset("broker", strimzi, kafka).finish(Engine())

    assert events == ["drop slot", "reset offsets", "delete topics", "create topics", "running"]
    assert [call.args[0] for call in kafka.empty_topics.call_args_list] == [TOPICS, TOPICS[:-1]]
