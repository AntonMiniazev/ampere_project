"""Validate staged dbt models and publish complete bounded Iceberg slices."""

from __future__ import annotations

import json
from datetime import date, timedelta
from pathlib import Path

from catalog import CONTRACT, attach_iceberg, connect, ident, literal, metadata, relation
from scope import FACTS, OLD
from tools.contracts.duckdb_conformance import validate_duckdb_table


def load_models(manifest: Path, layer: str) -> dict:
    """Require all and only the contract's published models from dbt."""
    nodes = json.loads(manifest.read_text(encoding="utf-8"))["nodes"]
    names = [
        node["alias"]
        for node in nodes.values()
        if node["resource_type"] == "model" and {layer, "publish"}.issubset(node["tags"])
    ]
    specs = {s.name: s for s in CONTRACT.layer_tables(f"ampere_{layer}")}
    if set(names) != specs.keys() or len(names) != len(specs):
        raise ValueError(f"dbt publication does not match the {layer} contract: {names}")
    return specs


def attach_staged(con, workspace: Path) -> None:
    """Attach the local staged output."""
    con.execute(f"ATTACH {literal(str(workspace.parent / 'staged.duckdb'))} AS staged (READ_ONLY)")


def key_equality(keys: tuple[str, ...]) -> str:
    """Match rows by their contracted key, including existing nullable keys."""
    return " AND ".join(
        f"target.{ident(key)} IS NOT DISTINCT FROM source.{ident(key)}" for key in keys
    )


def _canonical_type(dtype: str) -> str:
    normalized = dtype.lower().replace(" ", "")
    return {"varchar": "string", "integer": "int", "timestamp": "timestamp_ntz"}.get(normalized, normalized)


def validate_staged_table(con, source: str, spec) -> None:
    """Validate columns and key grain before any Iceberg mutation."""
    checked = [(name, _canonical_type(dtype)) for name, dtype, *_ in con.execute(f"DESCRIBE {source}").fetchall()]
    expected = [(column["name"], _canonical_type(column["type_text"])) for column in spec.columns]
    if checked != expected:
        raise ValueError(f"Schema mismatch in {source}: expected {expected}, observed {checked}")
    keys = spec.publication["merge_keys"]
    if not keys:
        raise ValueError(f"No merge keys in contract for {spec.name}")
    null_keys = " OR ".join(f"{ident(key)} IS NULL" for key in keys)
    if con.execute(f"SELECT 1 FROM {source} WHERE {null_keys} LIMIT 1").fetchone():
        raise ValueError(f"Null publication key in {source}")
    if spec.name in FACTS and con.execute(f"SELECT 1 FROM {source} WHERE order_date IS NULL LIMIT 1").fetchone():
        raise ValueError(f"Null order date in {source}")
    grouping = ", ".join(map(ident, keys))
    if con.execute(f"SELECT 1 FROM {source} GROUP BY {grouping} HAVING count(*) > 1 LIMIT 1").fetchone():
        raise ValueError(f"Duplicate publication key in {source}")


def merge_slice(
    con,
    source: str,
    target: str,
    spec,
    target_predicate: str,
    source_predicate: str = "true",
) -> None:
    """Upsert changed business values and remove stale rows only inside this slice."""
    keys = spec.publication["merge_keys"]
    join = key_equality(keys)
    selected = f"(SELECT * FROM {source} WHERE {source_predicate})"
    if con.execute(f"SELECT 1 FROM {selected} LIMIT 1").fetchone():
        changed = " OR ".join(
            f"target.{ident(name)} IS DISTINCT FROM source.{ident(name)}"
            for column in spec.columns
            if (name := column["name"]) not in keys and name not in {"_silver_run_id", "_silver_build_ts"}
        )
        update = f"WHEN MATCHED AND ({changed}) THEN UPDATE " if changed else ""
        con.execute(
            f"MERGE INTO {target} AS target USING {selected} AS source "
            f"ON ({join}) AND ({target_predicate}) {update}"
            "WHEN NOT MATCHED THEN INSERT BY NAME"
        )
    # DuckDB-Iceberg accepts upsert and DELETE as independent commits.
    # The ledger retains the previous complete table set until all finish.
    con.execute(
        f"DELETE FROM {target} AS target WHERE ({target_predicate}) "
        f"AND NOT EXISTS (SELECT 1 FROM {selected} AS source WHERE {join})"
    )


def synchronize_gold(con, source: str, target: str, spec, mode: str, months: list[str]) -> None:
    """Synchronize each complete selected month, including empty months."""
    if mode == "full":
        months = [
            month.isoformat()
            for (month,) in con.execute(
                f"SELECT month FROM {source} UNION SELECT month FROM {target} ORDER BY month"
            ).fetchall()
        ]
    for value in months:
        month = date.fromisoformat(value).replace(day=1).isoformat()
        merge_slice(con, source, target, spec, f"target.month = DATE '{month}'", f"month = DATE '{month}'")


def synchronize_partitioned_fact(con, source: str, target: str, spec, mode: str) -> None:
    """Use daily or weekly date slices on the Raw-derived partitioned facts."""
    old = target if mode == "full" else (
        f"(SELECT * FROM {OLD}.{ident(spec.name)} WHERE order_id IN "
        "(SELECT order_id FROM ampere_work.silver_control.affected_order_ids))"
    )
    width = 7 if mode == "full" else 1
    expr = "date_trunc('week', order_date)::DATE" if width == 7 else "order_date"
    periods = con.execute(
        f"SELECT {expr} AS day FROM {source} UNION SELECT {expr} AS day FROM {old} ORDER BY day"
    ).fetchall()
    for (start,) in periods:
        if start is None:
            raise ValueError(f"Null order date in {target}")
        stop = start + timedelta(days=width)
        days = f"order_date >= DATE '{start}' AND order_date < DATE '{stop}'"
        bounds = f"target.order_date >= DATE '{start}' AND target.order_date < DATE '{stop}'"
        if mode == "daily":
            bounds += (
                " AND target.order_id IN (SELECT order_id FROM "
                "ampere_work.silver_control.affected_order_ids)"
            )
        merge_slice(con, source, target, spec, bounds, days)


def synchronize_full_fact(con, source: str, target: str, spec) -> None:
    """Bound unpartitioned fact MERGEs by order ID."""
    minimum, maximum = con.execute(
        "SELECT min(order_id), max(order_id) FROM "
        f"(SELECT order_id FROM {source} UNION ALL SELECT order_id FROM {target})"
    ).fetchone()
    if minimum is None:
        return
    width = 100_000
    for start in range(minimum, maximum + 1, width):
        stop = start + width
        bounds = f"target.order_id >= {start} AND target.order_id < {stop}"
        rows = f"order_id >= {start} AND order_id < {stop}"
        merge_slice(con, source, target, spec, bounds, rows)


def publish(con, layer: str, mode: str, specs: dict, months: list[str], previous: dict) -> None:
    """Validate complete staged outputs, then apply the contracted slices."""
    attach_iceberg(con, layer, "publish_target", read_only=False)
    for name, spec in specs.items():
        source = relation("staged", layer, name)
        target = relation("publish_target", f"ampere_{layer}", name)
        validate_staged_table(con, source, spec)
        validate_duckdb_table(con, target, spec)
        if mode == "daily" and metadata(con, target)[0] != previous["tables"][name]["uuid"]:
            raise RuntimeError(f"{target} was recreated. Run a full rebuild.")

    for name, spec in sorted(specs.items()):
        source = relation("staged", layer, name)
        target = relation("publish_target", f"ampere_{layer}", name)
        if layer == "gold":
            synchronize_gold(con, source, target, spec, mode, months)
        elif name in FACTS and spec.partition_spec:
            synchronize_partitioned_fact(con, source, target, spec, mode)
        elif mode == "full" and name in FACTS:
            synchronize_full_fact(con, source, target, spec)
        elif name in FACTS:
            selected = (
                "target.order_id IN (SELECT order_id FROM "
                "ampere_work.silver_control.affected_order_ids)"
            )
            merge_slice(con, source, target, spec, selected)
        else:
            merge_slice(con, source, target, spec, "true")
        print(f"Published {layer}.{name}", flush=True)


def published_versions(workspace: Path, layer: str) -> dict:
    """Capture committed snapshot IDs using a fresh REST catalog connection."""
    with connect(workspace) as con:
        attach_iceberg(con, layer, "publish_target", read_only=True)
        versions = {}
        for spec in CONTRACT.layer_tables(f"ampere_{layer}"):
            target = relation("publish_target", f"ampere_{layer}", spec.name)
            uuid, snapshot_id = metadata(con, target)
            versions[spec.name] = {"uuid": uuid, "snapshot_id": snapshot_id}
        return versions
