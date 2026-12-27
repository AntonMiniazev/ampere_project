"""Regenerate the Ampere pipeline layers of the canonical Iceberg contract."""

import argparse
import json
from copy import deepcopy
from pathlib import Path
from tempfile import NamedTemporaryFile

from sqlalchemy import BigInteger, Boolean, Date, DateTime, Integer, Numeric, String
from sqlalchemy.dialects.postgresql import dialect

from docker.ampere_bootstrap.model.cdc_tables import TABLES
from docker.ampere_bootstrap.model.persistence.schema import build_schema
from tools.contracts.ampere_contract import (
    CONTRACT_VERSION,
    DEFAULT_CONTRACT_PATH,
    EVENT_COLUMNS,
    load_contract,
)

SOURCE = "ampere_source"
CDC_TABLES = frozenset(TABLES)
SNAPSHOT_TABLES = frozenset({
    "assortment",
    "delivery_costing",
    "stores",
    "zones",
    "product_categories",
    "delivery_type",
    "order_statuses",
})
PROFILE = "ampere_raw_events"
MONTH_COLUMNS = {
    "orders": "order_date",
    "order_product": "order_date",
    "order_status_history": "status_datetime",
    "payments": "payment_date",
    "delivery_tracking": "assigned_at",
}


def iceberg_type(source_type) -> str:
    """Widen PostgreSQL smallint to the Iceberg integer representation."""
    if isinstance(source_type, BigInteger):
        return "bigint"
    if isinstance(source_type, DateTime) and not source_type.timezone:
        return "timestamp_ntz"
    if isinstance(source_type, Numeric) and source_type.precision is not None and source_type.scale is not None:
        if 0 <= source_type.scale <= source_type.precision <= 38:
            return f"decimal({source_type.precision},{source_type.scale})"
    for kind, target in ((Boolean, "boolean"), (Integer, "int"), (Date, "date"), (String, "string")):
        if isinstance(source_type, kind):
            return target
    raise ValueError(f"Unsupported source type: {source_type}")


def validate_capture_policy(source_names: set[str]) -> None:
    overlap = CDC_TABLES & SNAPSHOT_TABLES
    configured = CDC_TABLES | SNAPSHOT_TABLES
    missing = source_names - configured
    stale = configured - source_names
    if overlap or missing or stale:
        raise ValueError(
            f"Invalid capture policy: overlap={sorted(overlap)}, "
            f"missing={sorted(missing)}, stale={sorted(stale)}"
        )


def generate_downstream(catalog: dict) -> None:
    """Materialize independent downstream contracts, preserving the public Gold interface."""
    layers = catalog["layers"]
    bronze = layers["ampere_bronze"] = {}
    catalog["physical_profiles"]["ampere_current"] = deepcopy(catalog["physical_profiles"][PROFILE])
    for name, raw in layers["ampere_raw"].items():
        layout = {"profile": "ampere_current"}
        if name in MONTH_COLUMNS and name != "delivery_tracking":
            layout["partition_spec"] = [{"source": MONTH_COLUMNS[name], "transform": "months"}]
        bronze[name] = {
            "columns": [
                {key: col[key] for key in ("name", "type_text", "position")}
                for col in raw["columns"] if not col["name"].startswith("_")
            ],
            "profile": {"physical_layout": layout},
        }

    silver = layers["ampere_silver"] = deepcopy(layers["silver"])
    layers["ampere_gold"] = deepcopy(layers["gold"])
    silver["dim_products"]["columns"].insert(1, {"name": "product_key", "type_text": "int"})
    silver["fact_orders"]["columns"].append({"name": "delivery_type_id", "type_text": "int"})

    tracking = silver["fact_delivery_tracking"]
    tracking["columns"][8:11] = [
        {"name": "status", "type_text": "string"},
        *({"name": name, "type_text": "timestamp_ntz"} for name in ("assigned_at", "picked_up_at", "delivered_at")),
    ]
    del tracking["columns"][0]
    tracking["publication"]["merge_keys"] = ["order_id"]
    history = silver["dim_client_preference_history"]
    history["columns"][6:9] = [{"name": "transition_order", "type_text": "int"}]
    history["publication"]["merge_keys"] = ["client_id", "transition_order"]
    history["publication"]["source_completeness"]["daily_refresh"] = "full_snapshot"
    for definition in silver.values():
        for position, column in enumerate(definition["columns"], 1):
            column["position"] = position


def generate(document: dict) -> None:
    """Refresh generated definitions in place without rewriting legacy policies."""
    if type(document["contract_version"]) is not int or document["contract_version"] not in (7, 8, CONTRACT_VERSION):
        raise ValueError("Expected a v7, v8 or v9 source contract")
    catalog = document["catalog"]["ampere"]
    tables = {}
    postgres = dialect()
    source_tables = build_schema(SOURCE).tables.values()
    validate_capture_policy({table.name for table in source_tables})
    for table in source_tables:
        columns = [
            {
                "name": col.name,
                "type_text": iceberg_type(col.type),
                "position": position,
                "source_nullable": col.nullable,
                "source_type": col.type.compile(dialect=postgres),
            }
            for position, col in enumerate(table.columns, 1)
        ]
        for name, data_type in EVENT_COLUMNS:
            columns.append({"name": name, "type_text": data_type, "position": len(columns) + 1})
        profile = {"physical_layout": {"profile": PROFILE}}
        if table.name in MONTH_COLUMNS:
            profile["physical_layout"]["partition_spec"] = [
                {"transform": "months", "source": MONTH_COLUMNS[table.name]}
            ]
            profile["maintenance"] = {"min_input_files": 3}
        tables[table.name] = {
            "columns": columns,
            "profile": profile,
            "ingestion": {
                "kind": "wal_cdc" if table.name in CDC_TABLES else "dictionary_snapshot",
                "source_schema": SOURCE,
                "source_table": table.name,
                "entity_keys": list(table.primary_key.columns.keys()),
                "event_identity": ["_event_id"],
                "source_order": ["_source_order"],
            },
        }
    document["contract_version"] = CONTRACT_VERSION
    catalog["layers"]["ampere_raw"] = tables
    catalog["physical_profiles"][PROFILE] = {
        "format_version": 2,
        "write": {"mode": "merge", "distribution": "none"},
        "maintenance": {
            "data_compaction": "conditional_binpack",
            "min_input_files": 5,
            "rewrite_manifests": "on_threshold",
            "manifest_count_threshold": 100,
        },
    }
    generate_downstream(catalog)
    inventory = catalog["table_inventory"]
    for layer, definitions in catalog["layers"].items():
        inventory[layer] = len(definitions)
    inventory["total"] = sum(len(layer) for layer in catalog["layers"].values())


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--contract", type=Path, default=DEFAULT_CONTRACT_PATH)
    parser.add_argument("--check", action="store_true", help="Fail on drift without writing.")
    args = parser.parse_args()
    original = json.loads(args.contract.read_text(encoding="utf-8"))
    if args.check:
        load_contract(args.contract)
        generated = deepcopy(original)
        generate(generated)
        if original != generated:
            parser.error("Ampere pipeline contract is stale. Regenerate the canonical contract.")
        return
    generate(original)
    with NamedTemporaryFile(dir=args.contract.parent, delete=False) as output:
        temp = Path(output.name)
    try:
        temp.write_text(json.dumps(original, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        load_contract(temp)
        temp.replace(args.contract)
    finally:
        temp.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
