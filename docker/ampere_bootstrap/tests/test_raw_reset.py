"""Exercise bootstrap metadata on local storage and isolate all checkpoint writes."""

from dataclasses import replace
from unittest.mock import Mock

import pytest
from pyiceberg.catalog.memory import InMemoryCatalog
from pyiceberg.exceptions import NoSuchTableError
from tools.contracts.ampere_contract import load_contract

from ampere_bootstrap import raw_reset
from ampere_bootstrap.iceberg import definition, ensure_table


def test_raw_monthly_layout_and_compaction():
    monthly = {
        "orders": "order_date",
        "order_product": "order_date",
        "order_status_history": "status_datetime",
        "payments": "payment_date",
        "delivery_tracking": "assigned_at",
    }
    for table in load_contract().layer_tables("ampere_raw"):
        plan = definition(table)
        fields = plan["partition_spec"].fields
        expected = [(monthly[table.name], "month")] if table.name in monthly else []
        assert [(plan["schema"].find_field(f.source_id).name, str(f.transform)) for f in fields] == expected
        assert table.maintenance["min_input_files"] == (3 if expected else 5)
        assert table.maintenance["data_compaction"] == "conditional_binpack"


def test_repeated_contract_initialization(tmp_path):
    catalog = InMemoryCatalog(
        "local", warehouse=tmp_path.as_uri(), **{"py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO"}
    )
    for target in load_contract().tables.values():
        catalog.create_namespace_if_not_exists(target.namespace)
        spec = definition(target)
        ensure_table(catalog, target, spec)
        original = catalog.load_table(spec["identifier"]).metadata_location
        ensure_table(catalog, target, spec)
        assert catalog.load_table(spec["identifier"]).metadata_location == original


def clients():
    catalog = Mock(properties={"warehouse": "ampere-raw"})
    catalog.name = "ampere-raw"
    storage = Mock()
    storage.list_objects_v2.return_value = {}
    return catalog, storage


def test_wrong_warehouse_stops_before_mutation():
    catalog, storage = clients()
    catalog.properties["warehouse"] = "raw"
    with pytest.raises(ValueError, match="warehouse"):
        raw_reset.reset_raw(catalog, storage, load_contract())
    assert not storage.mock_calls
    assert not catalog.method_calls


def test_failed_rebuild_does_not_publish_readiness():
    catalog, storage = clients()
    catalog.create_table.side_effect = RuntimeError("failed to initialize")
    with pytest.raises(RuntimeError, match="failed to initialize"):
        raw_reset.reset_raw(catalog, storage, load_contract())
    storage.delete_object.assert_called_once_with(Bucket="ampere-raw", Key=raw_reset.READY)
    storage.put_object.assert_not_called()


def test_partial_checkpoint_deletion_blocks_rebuild():
    catalog, storage = clients()
    storage.list_objects_v2.return_value = {"Contents": [{"Key": raw_reset.PREFIX + "offsets/1"}]}
    storage.delete_objects.return_value = {"Errors": [{"Code": "AccessDenied"}]}
    with pytest.raises(RuntimeError, match="checkpoints"):
        raw_reset.reset_raw(catalog, storage, load_contract())
    catalog.create_table.assert_not_called()
    storage.put_object.assert_not_called()


def test_retry_purges_only_owned_tables_and_drains_checkpoint_pages(monkeypatch):
    catalog, storage = clients()
    catalog.purge_table.side_effect = NoSuchTableError("already removed")
    pages = [[{"Key": raw_reset.PREFIX + name}] for name in ("one", "two")]
    storage.list_objects_v2.side_effect = [{"Contents": page} for page in pages] + [{}]
    storage.delete_objects.side_effect = [{"Deleted": page} for page in pages]
    create = Mock()
    monkeypatch.setattr(raw_reset, "ensure_table", create)
    contract = load_contract()
    raw_reset.reset_raw(catalog, storage, contract)
    expected = [("ampere_raw", t.name) for t in contract.layer_tables("ampere_raw")]
    assert [call.args[0] for call in catalog.purge_table.call_args_list] == expected
    assert create.call_count == len(expected)
    for call in storage.list_objects_v2.call_args_list:
        assert call.kwargs == {"Bucket": "ampere-raw", "Prefix": "checkpoints/ampere_raw/", "MaxKeys": 1000}
    storage.put_object.assert_called_once_with(Bucket="ampere-raw", Key=raw_reset.READY, Body=b"")


def test_supported_bronze_upgrade_preserves_table_identity(tmp_path):
    catalog = InMemoryCatalog(
        "local", warehouse=tmp_path.as_uri(), **{"py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO"}
    )
    target = load_contract().table("bronze", "orders")
    catalog.create_namespace(target.namespace)
    before = catalog.create_table(**definition(replace(target, columns=target.columns[:-6], sort_order=())))
    ensure_table(catalog, target, definition(target))
    after = catalog.load_table(before.name())
    assert after.metadata.table_uuid == before.metadata.table_uuid
    assert tuple(field.name for field in after.schema().fields) == target.column_names
    assert all(not field.required for field in after.schema().fields[-6:])

@pytest.mark.parametrize("layer", ["bronze", "silver", "gold"])
def test_downstream_initialization_is_scoped(monkeypatch, layer):
    from ampere_bootstrap import initialize_downstream

    warehouse = f"ampere-{layer}"
    catalog = Mock(properties={"warehouse": warehouse})
    catalog.name = warehouse
    open_catalog = Mock(return_value=catalog)
    ensure_table = Mock()
    monkeypatch.setattr(initialize_downstream, "open_catalog", open_catalog)
    monkeypatch.setattr(initialize_downstream, "ensure_table", ensure_table)
    key = f"ICEBERG_{layer.upper()}_WAREHOUSE"
    monkeypatch.setenv(key, layer)
    with pytest.raises(ValueError, match="must select"):
        initialize_downstream.initialize(f"ampere_{layer}")
    open_catalog.assert_not_called()
    monkeypatch.setenv(key, warehouse)
    initialize_downstream.initialize(f"ampere_{layer}")
    catalog.create_namespace_if_not_exists.assert_called_once_with(f"ampere_{layer}")
    assert ensure_table.call_count == {"bronze": 16, "silver": 18, "gold": 8}[layer]
    assert all(call.args[1].namespace == f"ampere_{layer}" for call in ensure_table.call_args_list)
