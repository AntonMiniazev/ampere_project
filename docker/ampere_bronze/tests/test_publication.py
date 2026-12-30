"""Exercise the two-stage Bronze protocol without contacting the cluster."""

from copy import deepcopy
import json
from unittest.mock import MagicMock, patch

import pytest

from ampere_bronze.main import RAW_PUBLICATIONS, freeze_input, run, table_specs, work_location

PREFIX = "s3a://ampere-bronze/publications"
ROOT = work_location(PREFIX, "a/run:id")
VERSION = {"uuid": "table-generation", "snapshot_id": 73}


def test_contract_keeps_every_business_column_and_physical_key():
    tables = {table.name: table for table in table_specs()}
    assert len(tables) == 16
    assert tables["delivery_tracking"].keys == ("order_id",)
    assert tables["order_product"].keys == ("order_id", "product_id")
    assert tables["costing"].keys == ("product_id", "store_id", "valid_from")
    for table in tables.values():
        assert table.columns == tuple(name for name in table.raw.column_names if not name.startswith("_"))


@pytest.mark.parametrize("path", ["file:///tmp/bronze", "s3a://bucket", "s3a://bucket/a/../b", "s3a://bucket/a?q=1"])
def test_require_dedicated_work_prefix(path):
    with pytest.raises(ValueError):
        work_location(path, "a/run:id")


def test_publish_only_after_both_stages_and_resume_completed_tables():
    state = {}
    events = []

    def begin(*_):
        return {"work": deepcopy(state), "previous": {}, "completed": False}

    def save(*args):
        state.clear()
        state.update(deepcopy(args[2]))

    def apply(_, table, *_args):
        events.append(("apply", table.name))
        if table.name == "order_product" and events.count(("apply", table.name)) == 1:
            raise RuntimeError("lost driver during commit")
        return VERSION.copy()

    with (
        patch("ampere_bronze.main.begin", side_effect=begin),
        patch("ampere_bronze.main.save_work", side_effect=save),
        patch("ampere_bronze.main.complete") as complete,
        patch("ampere_bronze.main.current_version", return_value=VERSION),
        patch("ampere_bronze.main.validate_target"),
        patch("ampere_bronze.main.rebuild_table", side_effect=apply),
    ):
        spark = MagicMock()
        run(spark, "full", "dimensions", "run", None, ROOT)
        assert len(state["tables"]) == 11
        complete.assert_not_called()

        with pytest.raises(RuntimeError, match="lost driver"):
            run(spark, "full", "facts", "run", None, ROOT)
        complete.assert_not_called()
        assert "order_product" not in state["tables"]

        run(spark, "full", "facts", "run", None, ROOT)
        assert events.count(("apply", "order_product")) == 2
        assert events.count(("apply", "orders")) == 1
        assert len(complete.call_args.args[2]["tables"]) == 16


def test_seed_checkpoint_requires_an_append_chain():
    from ampere_bronze.streaming import append_boundary

    first = {"snapshot-id": 1, "timestamp-ms": 100, "summary": {"operation": "append"}}
    second = {"snapshot-id": 2, "parent-snapshot-id": 1, "timestamp-ms": 200, "summary": {"operation": "append"}}
    assert append_boundary({"snapshots": [first, second]}, 1, 2) == 101
    third = {"snapshot-id": 3, "parent-snapshot-id": 2, "timestamp-ms": 300, "summary": {"operation": "append"}}
    assert append_boundary({"snapshots": [first, second, third]}, 1, 3) == 101
    third["timestamp-ms"] = 199
    with pytest.raises(RuntimeError, match="timestamps regressed"):
        append_boundary({"snapshots": [first, second, third]}, 1, 3)
    with pytest.raises(RuntimeError, match="checkpoint"):
        append_boundary({"snapshots": [second]}, 1, 2)
    second["summary"]["operation"] = "overwrite"
    with pytest.raises(RuntimeError, match="non-append"):
        append_boundary({"snapshots": [first, second]}, 1, 2)


def test_daily_handoff_uses_raw_manifest_instead_of_newer_current_versions():
    spark = MagicMock()
    raw_id = "a" * 64
    tables = table_specs()
    versions = {table.name: VERSION.copy() for table in tables}
    spark.read.text.return_value.take.return_value = [{"value": json.dumps(versions)}]
    with patch("ampere_bronze.main.current_version") as current:
        frozen = freeze_input(spark, tables, ROOT, raw_id)
    current.assert_not_called()
    assert frozen["raw"] == versions
    spark.read.text.assert_called_once_with(f"{RAW_PUBLICATIONS}/{raw_id}.json", wholetext=True)
