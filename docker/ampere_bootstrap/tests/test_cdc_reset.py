"""Exercise the destructive workflow using fake admin clients."""

from contextlib import contextmanager
from pathlib import Path

from ampere_bootstrap.cdc_reset import TOPICS, CdcReset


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

    def kafka(self, command, action, *args):
        if action == "--list":
            return "\n".join(sorted(topics))
        if action == "--delete":
            name = args[1].replace("\\.", ".")
            topics.remove(name)
            old_topics.remove(name)
        elif action == "--create":
            name = args[1]
            assert name not in old_topics
            topics.add(name)
        else:
            assert command == "kafka-get-offsets"
            name = args[0].replace("\\.", ".")
            assert name in topics
            return f"{name}:0:0"
        events.append((action, name))
        return ""

    def set_state(self, state):
        assert state == "running"
        assert topics == {*TOPICS, "unrelated"}
        assert old_topics == {"unrelated"}
        events.append(state)

    monkeypatch.setattr(CdcReset, "_kafka", kafka)
    monkeypatch.setattr(CdcReset, "_kubectl", lambda self, *args: events.append("reset offsets"))
    monkeypatch.setattr(CdcReset, "_connector", lambda self: {"metadata": {}})
    monkeypatch.setattr(CdcReset, "_set_state", set_state)
    monkeypatch.setattr(CdcReset, "_running", lambda self: True)
    monkeypatch.setattr(CdcReset, "_slot_active", staticmethod(lambda engine: True))
    CdcReset("test", Path("."), "broker", Path("admin.properties")).finish(Engine())
    assert events[:2] == ["drop slot", "reset offsets"]
    assert events[-1] == "running"
