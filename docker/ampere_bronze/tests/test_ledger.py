"""Exercise the publication state machine with an in-memory relational store."""

from contextlib import contextmanager
import json
import sqlite3

import pytest
from psycopg.types.json import Jsonb

from tools.contracts import publications as ledger


@pytest.fixture
def store(monkeypatch):
    """Adapt PostgreSQL parameters and JSON to SQLite without accessing a real DSN."""
    db = sqlite3.connect(":memory:")
    db.execute("ATTACH ':memory:' AS ampere_pipeline")
    db.execute("""CREATE TABLE ampere_pipeline.publications(
        seq INTEGER PRIMARY KEY, layer TEXT, id TEXT, mode TEXT, input_id TEXT,
        upstream_seq INTEGER, work TEXT DEFAULT '{}', output TEXT, completed_at TEXT, UNIQUE(layer,id))""")
    db.create_function("clock_timestamp", 0, lambda: "now")

    def row(cursor, values):
        return {
            field[0]: json.loads(value) if value and field[0] in {"work", "output"} else value
            for field, value in zip(cursor.description, values, strict=True)
        }

    db.row_factory = row

    class Adapter:
        def execute(self, sql, params):
            args = [json.dumps(arg.obj) if isinstance(arg, Jsonb) else arg for arg in params]
            return db.execute(sql.replace("%s", "?"), args)

    @contextmanager
    def transaction():
        with db:
            yield Adapter()

    monkeypatch.setattr(ledger, "_transaction", transaction)
    yield
    db.close()


def publish(layer, name, mode="full", source=None):
    ledger.begin(layer, name, mode, source)
    output = {"tables": {"test": {"uuid": name, "snapshot_id": 72}}}
    ledger.complete(layer, name, output)
    return output


def test_retry_and_catchup(store):
    with pytest.raises(RuntimeError, match="full rebuild"):
        ledger.begin("bronze", "first", "daily")
    publish("bronze", "b")
    previous = publish("silver", "s")
    first = publish("bronze", "b1", "daily")
    second = publish("bronze", "b2", "daily")
    with pytest.raises(RuntimeError, match="latest"):
        ledger.begin("silver", "s1", "daily", "b1")
    request = ("silver", "s1", "daily", "b2")
    assert ledger.begin(*request)["pending"] == [first, second]
    ledger.save_work("silver", "s1", {"months": ["2026-01-01"]})
    third = publish("bronze", "b3", "daily")
    retry = ledger.begin(*request)
    assert retry["inputs"] == second
    assert retry["previous"] == previous
    assert retry["work"] == {"months": ["2026-01-01"]}
    with pytest.raises(RuntimeError, match="pending"):
        ledger.begin("silver", "s2", "daily")
    ledger.complete("silver", "s1", second)
    assert ledger.begin(*request)["completed"]
    assert ledger.begin("silver", "s2", "daily")["pending"] == [third]


def test_rebuild_fences_partial_publications_and_cache(store):
    publish("bronze", "b")
    publish("silver", "s")
    publish("gold", "g")
    ledger.require_latest_gold("g")
    ledger.begin("gold", "interrupted", "daily")
    with pytest.raises(RuntimeError, match="latest"):
        ledger.require_latest_gold("g")
    publish("gold", "replacement")
    with pytest.raises(RuntimeError, match="superseded"):
        ledger.complete("gold", "interrupted", {"tables": {"t": {}}})
    publish("bronze", "new")
    with pytest.raises(RuntimeError, match="upstream rebuild"):
        ledger.begin("silver", "s2", "daily")
    publish("silver", "fresh")
    assert ledger.begin("silver", "again", "daily")["pending"] == []
