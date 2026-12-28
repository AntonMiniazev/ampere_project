"""Run both dbt layers on a disposable local DuckDB fixture."""

from __future__ import annotations

import os
import shlex
import subprocess
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import yaml

from catalog import CONTRACT, ident, literal, relation
from publish import load_models, validate_staged_table

COMPONENT = Path(__file__).resolve().parents[1]

BRONZE_ROWS = {
    "stores": [(1, "Budapest", "Store One")],
    "zones": [(10, 1, "Central")],
    "product_categories": [(1, "Produce")],
    "products": [
        (21, 8, "Apples", 10, "each", 1, 1, "2026-01-01", "2026-01-05"),
        (22, 8, "Apples", 10, "each", 1, 1, "2026-01-05", None),
    ],
    "assortment": [(21, 1), (22, 1)],
    "costing": [(21, 1, "2026-01-01", 3, None), (22, 1, "2026-01-05", 3, None)],
    "delivery_type": [(1, "Bicycle")],
    "delivery_costing": [(10, 1, 2)],
    "order_statuses": [(1, "Created"), (2, "Packing"), (3, "On delivery"), (4, "Delivered")],
    "clients": [
        (1, "Customer", 1, "2026-01-01", "2026-01-09", True),
        (2, "Second customer", 1, "2026-01-01", None, False),
    ],
    "delivery_resource": [(1, "Courier", 1, 1, "2026-01-01", "2026-01-01", True)],
    "orders": [
        (100, 1, "2026-01-07", 1, 1, 10, 10, 1, 20),
        (101, 2, "2026-01-07", 1, 1, 10, 10, 1, 10),
    ],
    "order_product": [(100, "2026-01-07", 21, 1, 10), (100, "2026-01-07", 22, 1, 10), (101, "2026-01-07", 22, 1, 10)],
    "order_status_history": [
        (100, 1, "2026-01-07 12:00:00"),
        (100, 3, "2026-01-07 12:15:00"),
        (100, 4, "2026-01-07 12:30:00"),
        (101, 1, "2026-01-07 12:00:00"),
        (101, 3, "2026-01-07 12:15:00"),
    ],
    "payments": [(100, 20, "card", "paid", "2026-01-07")],
    "delivery_tracking": [
        (100, 1, "delivered", "2026-01-07 12:00:00", "2026-01-07 12:15:00", "2026-01-07 12:30:00"),
        (101, 1, "picked_up", "2026-01-07 12:00:00", "2026-01-07 12:15:00", None),
    ],
}

ICEBERG_TYPES = {"string": "VARCHAR", "timestamp_ntz": "TIMESTAMP"}


def fixture(path: Path) -> None:
    """Seed delivered and in-transit orders across two physical product versions."""
    with duckdb.connect(str(path)) as con:
        con.execute("CREATE SCHEMA bronze")
        for spec in CONTRACT.layer_tables("ampere_bronze"):
            cols = ", ".join(
                f"{ident(c['name'])} {ICEBERG_TYPES.get(c['type_text'], c['type_text'])}"
                for c in spec.columns
            )
            table = f"bronze.{ident(spec.name)}"
            con.execute(f"CREATE TABLE {table} ({cols})")
            marks = ", ".join("?" for _ in spec.columns)
            con.executemany(f"INSERT INTO {table} VALUES ({marks})", BRONZE_ROWS[spec.name])


def dbt_build(dir_path: Path, layer: str, attachments: dict[str, Path], *, months: str = "") -> dict:
    """Build one dbt selection using fully local source and output catalogs."""
    target = dir_path / f"target_{layer}"
    profile_dir = dir_path / f"profiles_{layer}"
    profile_dir.mkdir()
    pipeline_dir = COMPONENT / "project"
    profile = {
        "ampere_analytics": {"target": "local", "outputs": {"local": {
            "type": "duckdb",
            "path": str(dir_path / "ampere_work.duckdb"),
            "schema": "main",
            "threads": 1,
            "attach": [{"path": str(path), "alias": alias} for alias, path in attachments.items()],
        }}}
    }
    (profile_dir / "profiles.yml").write_text(yaml.safe_dump(profile),encoding="utf-8")
    dbt = shlex.split(os.getenv("AMPERE_DBT_TEST_COMMAND", "dbt"))
    subprocess.run(
        [
            *dbt, "build", "--select", f"tag:{layer}",
            "--project-dir", str(pipeline_dir), "--profiles-dir", str(profile_dir),
            "--target-path", str(target),
        ],
        check=True,
        env={
            **os.environ,
            "ICEBERG_RUN_MODE": "daily_refresh" if months else "full_history",
            "GOLD_AFFECTED_MONTHS": months,
            "BUDGET_DAILY_CSV_PATH": (COMPONENT / "budget_parameters_daily.csv").as_posix(),
            "DBT_LOG_PATH": str(dir_path / "logs"),
        },
    )
    return load_models(target / "manifest.json", layer)


class DbtFixtureTests(unittest.TestCase):
    def test_complete_local_chain(self):
        with TemporaryDirectory() as temp:
            directory = Path(temp)
            paths = {layer: directory / f"fixture_{layer}.duckdb" for layer in ("bronze", "silver", "gold")}
            fixture(paths["bronze"])
            models = {}
            for layer, upstream in (("silver", "bronze"), ("gold", "silver")):
                models[layer] = dbt_build(directory, layer, {
                    f"iceberg_{upstream}": paths[upstream],
                    f"iceberg_{layer}": paths[layer],
                })
            with duckdb.connect(":memory:") as con:
                for layer in ("silver", "gold"):
                    con.execute(f"ATTACH {literal(str(paths[layer]))} AS iceberg_{layer}")
                    for name, spec in models[layer].items():
                        validate_staged_table(con, relation(f"iceberg_{layer}", layer, name), spec)
                self.assertEqual(con.execute("""
                    SELECT transition_order, is_churned
                    FROM iceberg_silver.silver.dim_client_preference_history WHERE client_id = 1 ORDER BY transition_order
                """).fetchall(), [(1, False), (2, True)])
                self.assertEqual(con.execute("""
                    SELECT order_id FROM iceberg_silver.silver.fact_delivery_tracking ORDER BY order_id
                """).fetchall(), [(100,), (101,)])
                self.assertEqual(con.execute("""
                    SELECT product_id, order_count FROM iceberg_gold.gold.marketing_product_sales_monthly_store
                """).fetchall(), [(8, 2)])
                self.assertEqual(con.execute("""
                    SELECT delivered_order_count FROM iceberg_gold.gold.delivery_courier_performance_monthly_store
                """).fetchall(), [(1,)])
                self.assertEqual(con.execute("""
                    SELECT client_id FROM iceberg_gold.gold.marketing_active_client_month
                """).fetchall(), [(1,)])
                self.assertEqual(con.execute("""
                    SELECT sum(order_count) FROM iceberg_gold.gold.marketing_sales_budget_monthly_store
                """).fetchone(), (1,))
