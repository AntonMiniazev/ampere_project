"""Provision contract tables through the Lakekeeper Iceberg REST catalog."""

import logging
import os

from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.table.sorting import UNSORTED_SORT_ORDER, SortDirection, SortField, SortOrder
from pyiceberg.transforms import IdentityTransform, MonthTransform
from pyiceberg.types import IcebergType, NestedField
from tools.contracts.ampere_contract import LEGACY_LAYERS, ResolvedTable, load_contract

# Spark TIMESTAMP stores an instant. TIMESTAMP_NTZ stores a local wall-clock value.
TYPES = {"bigint": "long", "timestamp": "timestamptz", "timestamp_ntz": "timestamp"}
TRANSFORMS = {"identity": IdentityTransform(), "months": MonthTransform()}


def open_catalog(warehouse: str) -> RestCatalog:
    """Connect with the existing Lakekeeper OAuth client and metadata-only file adapter."""
    return RestCatalog(
        warehouse,
        uri=os.environ["LAKEKEEPER_URI"],
        warehouse=warehouse,
        credential=os.environ["LAKEKEEPER_CLIENT_ID"] + ":" + os.environ["LAKEKEEPER_CLIENT_SECRET"],
        scope=os.environ["LAKEKEEPER_SCOPE"],
        **{
            "oauth2-server-uri": os.environ["LAKEKEEPER_OAUTH_URI"],
            "header.X-Iceberg-Access-Delegation": "client-managed",
            "py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO",
        },
    )


def definition(table: ResolvedTable) -> dict:
    """Translate the contract into PyIceberg create arguments before any mutation."""
    fields = []
    for index, column in enumerate(table.columns, 1):
        kind = column["type_text"]
        field_type = IcebergType.model_validate(TYPES.get(kind, kind))
        fields.append(NestedField(index, column["name"], field_type, required=False))
    schema = Schema(*fields)
    partitions = []
    for index, item in enumerate(table.partition_spec, 1000):
        source = item["source"]
        transform = TRANSFORMS[item["transform"]]
        name = source if item["transform"] == "identity" else f"{source}_month"
        partitions.append(
            PartitionField(source_id=schema.find_field(source).field_id, field_id=index, transform=transform, name=name)
        )
    order = [
        SortField(
            source_id=schema.find_field(item["source"]).field_id,
            transform=IdentityTransform(),
            direction=SortDirection(item["direction"]),
        )
        for item in table.sort_order
    ]
    properties = {
        "format-version": str(table.format_version),
        "write.distribution-mode": table.write.get("distribution", "none"),
    }
    if "target_file_size_bytes" in table.write:
        properties["write.target-file-size-bytes"] = str(table.write["target_file_size_bytes"])
    return {
        "identifier": (table.namespace, table.name),
        "schema": schema,
        "partition_spec": PartitionSpec(*partitions),
        "sort_order": SortOrder(*order) if order else UNSORTED_SORT_ORDER,
        "properties": properties,
    }


def _evolve(table: Table, target: ResolvedTable, schema: Schema) -> None:
    """Allow only the existing nullable Bronze lineage and order-zone migrations."""
    allowed = set()
    if target.layer == "bronze":
        allowed.update({"_dataset_id", "_source_row_id", "_source_batch_sequence", "_source_change_id"})
    if (target.layer, target.name) in {("raw", "orders"), ("bronze", "orders"), ("silver", "fact_orders")}:
        allowed.update({"order_zone_id", "preferred_zone_id_at_order"})
    observed = [(f.name, f.field_type) for f in table.schema().fields]
    expected = [(f.name, f.field_type) for f in schema.fields]
    missing = expected[len(observed) :]
    if observed != expected[: len(observed)] or any(name not in allowed for name, _ in missing):
        raise ValueError(f"Unexpected schema for {table.name()}")
    if missing:
        with table.update_schema() as update:
            for name, kind in missing:
                update.add_column(name, kind, required=False)


def _ordering(schema: Schema, order: SortOrder) -> list:
    """Compare sort columns by name because migrated field IDs can differ."""
    return [(schema.find_field(f.source_id).name, f.transform, f.direction, f.null_order) for f in order.fields]


def ensure_table(catalog: RestCatalog, target: ResolvedTable, spec: dict, *, fresh: bool = False) -> None:
    """Create or reconcile one table and reject incompatible active metadata."""
    if fresh:
        table = catalog.create_table(**spec)
    else:
        try:
            table = catalog.load_table(spec["identifier"])
        except NoSuchTableError:
            table = catalog.create_table(**spec)
        _evolve(table, target, spec["schema"])
    schema = table.schema()
    expected = spec["schema"]
    if [(f.name, f.field_type) for f in schema.fields] != [(f.name, f.field_type) for f in expected.fields]:
        raise ValueError(f"Schema mismatch for {table.name()}")
    properties = {**table.properties, "format-version": str(table.metadata.format_version)}
    for key, value in spec["properties"].items():
        if properties.get(key) != value:
            raise ValueError(f"Unexpected {key} for {table.name()}")
    if [(schema.find_field(f.source_id).name, f.transform) for f in table.spec().fields] != [
        (expected.find_field(f.source_id).name, f.transform) for f in spec["partition_spec"].fields
    ]:
        raise ValueError(f"Partition mismatch for {table.name()}")
    order = _ordering(expected, spec["sort_order"])
    if order and not fresh and _ordering(schema, table.sort_order()) != order:
        with table.update_sort_order() as update:
            for source, transform, direction, nulls in order:
                method = update.asc if direction == SortDirection.ASC else update.desc
                method(source, transform, nulls)
    if _ordering(schema, table.sort_order()) != order:
        raise ValueError(f"Sort mismatch for {table.name()}")
    logging.getLogger(__name__).info("Validated %s.%s.%s", target.layer, target.namespace, target.name)


def main() -> None:
    """Initialize the four legacy warehouses without touching the parallel Raw layer."""
    logging.basicConfig(level=logging.INFO)
    contract = load_contract()
    for layer in LEGACY_LAYERS:
        catalog = open_catalog(os.environ[f"ICEBERG_{layer.upper()}_WAREHOUSE"])
        tables = contract.layer_tables(layer)
        for namespace in sorted({t.namespace for t in tables}):
            catalog.create_namespace_if_not_exists(namespace)
        for table in tables:
            ensure_table(catalog, table, definition(table))


if __name__ == "__main__":
    main()
