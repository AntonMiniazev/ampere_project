"""Keep Raw bootstrap scoped to the parallel warehouse and fail closed on error."""

from unittest.mock import Mock, patch

import pytest

from ampere_bootstrap import raw_reset


def test_wrong_warehouse_stops_before_sql():
    spark = Mock()
    spark.conf.get.return_value = "raw"
    with pytest.raises(ValueError, match="warehouse"):
        raw_reset.reset_raw(spark, Mock(), Mock())
    spark.sql.assert_not_called()


def test_failed_rebuild_does_not_publish_readiness():
    spark = Mock()
    spark.conf.get.return_value = "ampere-raw"
    contract = Mock()
    table = Mock(layer="ampere_raw", namespace="ampere_raw")
    table.name = "orders"
    contract.layer_tables.return_value = (table,)
    fs = Mock()
    fs.exists.side_effect = [True, True, False]
    create = Mock(side_effect=RuntimeError("failed to initialize"))
    with (
        patch.object(raw_reset, "checkpoint_path", side_effect=[(fs, "root"), (fs, "ready")]),
        pytest.raises(RuntimeError, match="failed to initialize"),
    ):
        raw_reset.reset_raw(spark, contract, create)
    fs.delete.assert_any_call("ready", False)
    fs.delete.assert_any_call("root", True)
    fs.createNewFile.assert_not_called()
