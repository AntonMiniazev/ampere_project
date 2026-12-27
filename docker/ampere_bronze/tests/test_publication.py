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


def test_publish_only_after_both_stages_and_reuse_successful_preparation():
    state = {}
    events = []

    def begin(*_):
        return {"work": deepcopy(state), "previous": {}, "completed": False}

    def save(*args):
        state.clear()
        state.update(deepcopy(args[2]))

    def prepare(_, table, *_args):
        events.append(("prepare", table.name))
        return {"staged": "unused", "changes": None}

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
        patch("ampere_bronze.main.prepare_table", side_effect=prepare),
        patch("ampere_bronze.main.apply_table", side_effect=apply),
        patch("ampere_bronze.main.delete_finished_staging") as clean,
    ):
        spark = MagicMock()
        run(spark, "full", "dimensions", "run", None, ROOT)
        assert len(state["tables"]) == 11
        complete.assert_not_called()
        clean.assert_not_called()

        with pytest.raises(RuntimeError, match="lost driver"):
            run(spark, "full", "facts", "run", None, ROOT)
        complete.assert_not_called()
        clean.assert_not_called()
        assert "order_product" in state["prepared"]
        assert "order_product" not in state["tables"]

        run(spark, "full", "facts", "run", None, ROOT)
        assert events.count(("prepare", "order_product")) == 1
        assert events.count(("apply", "order_product")) == 2
        assert events.count(("apply", "orders")) == 1
        assert len(complete.call_args.args[2]["tables"]) == 16
        clean.assert_called_once_with(spark, ROOT)


def test_recreated_raw_is_rejected_before_a_daily_write():
    from ampere_bronze.main import prepare_table

    before = {**VERSION, "raw_uuid": "old-raw"}
    table = table_specs()[0]
    with (
        patch("ampere_bronze.main.validate_target"),
        patch("ampere_bronze.main.current_version", return_value=VERSION),
        patch("ampere_bronze.main.read_version") as read,
        pytest.raises(RuntimeError, match="recreated"),
    ):
        prepare_table(MagicMock(), table, "daily", VERSION, before, ROOT)
    read.assert_not_called()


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
