"""Verify invalidation, snapshot boundaries and scoped writes without live catalogs."""

import unittest
from types import SimpleNamespace
from unittest.mock import patch

import duckdb

from catalog import CONTRACT, pinned_sql
from publish import merge_slice
from scope import client_transition_dates, gold_months, prepare_changed_rows, write_affected_ids


class ChangeScopeTests(unittest.TestCase):
    def setUp(self):
        self.con = duckdb.connect(":memory:")
        self.addCleanup(self.con.close)
        self.con.execute("ATTACH ':memory:' AS iceberg_bronze")
        self.con.execute("ATTACH ':memory:' AS staged")
        self.con.execute("ATTACH ':memory:' AS ampere_work")
        self.con.execute("USE ampere_work")
        self.con.execute("CREATE SCHEMA iceberg_bronze.bronze")
        self.con.execute("CREATE SCHEMA staged.silver")
        self.con.execute("CREATE SCHEMA previous_silver")
        self.con.execute("CREATE SCHEMA silver_control")
        self.con.execute("""
            CREATE TABLE iceberg_bronze.bronze.orders AS
            SELECT 10 AS id, 1 AS client_id, DATE '2026-01-10' AS order_date
            UNION ALL SELECT 11, 2, DATE '2026-05-10'
        """)
        self.con.execute("""
            CREATE TABLE iceberg_bronze.bronze.clients AS
            SELECT 1 AS id, 1 AS preferred_store_id, DATE '2026-01-01' AS registration_date,
                   DATE '2026-04-12' AS updated_at, true AS churned
        """)
        self.con.execute("""
            CREATE TABLE previous_silver.dim_clients AS
            SELECT 1 AS client_id, 1 AS preferred_store_id, DATE '2026-01-01' AS registration_date,
                   DATE '2026-01-01' AS updated_at, false AS is_churned
        """)
        self.con.execute("""
            CREATE TABLE previous_silver.dim_client_preference_history AS
            SELECT DATE '2026-01-01' AS effective_from
        """)
        self.con.execute("CREATE TABLE silver_control.clients AS SELECT * FROM iceberg_bronze.bronze.clients")
        self.con.execute("CREATE TABLE silver_control.orders AS SELECT * FROM iceberg_bronze.bronze.orders WHERE id = 11")
        self.con.execute("""
            CREATE TABLE previous_silver.fact_orders AS
            SELECT id AS order_id, order_date FROM iceberg_bronze.bronze.orders
        """)
        self.con.execute("CREATE TABLE staged.silver.fact_orders AS SELECT * FROM previous_silver.fact_orders")
        self.con.execute("CREATE TABLE previous_silver.budget_orders_sales (budget_date DATE)")
        self.con.execute("CREATE TABLE staged.silver.budget_orders_sales (budget_date DATE)")

    def test_churn_does_not_invalidate_registration_month(self):
        write_affected_ids(self.con, {"clients", "orders"})
        self.assertEqual(
            self.con.execute("SELECT * FROM silver_control.affected_order_ids ORDER BY order_id").fetchall(),
            [(10, False), (11, True)],
        )
        self.assertEqual(gold_months(self.con, {"clients", "orders"}), ["2026-04-01", "2026-05-01"])

    def test_removed_client_invalidates_from_registration(self):
        self.con.execute("DELETE FROM iceberg_bronze.bronze.clients")
        days = self.con.execute(
            f"SELECT day FROM ({client_transition_dates()}) AS changed WHERE day IS NOT NULL"
        ).fetchall()
        self.assertEqual([day.isoformat() for (day,) in days], ["2026-01-01"])


class ChangedTableTests(unittest.TestCase):
    def test_snapshot_diff_emits_inserts_deletes_and_both_update_images(self):
        with duckdb.connect(":memory:") as con:
            con.execute("ATTACH ':memory:' AS iceberg_bronze")
            con.execute("ATTACH ':memory:' AS ampere_work")
            con.execute("USE ampere_work")
            con.execute("CREATE SCHEMA iceberg_bronze.bronze")
            tables = {spec.name for spec in CONTRACT.layer_tables("ampere_bronze")}
            for name in tables:
                con.execute(f"CREATE TABLE iceberg_bronze.bronze.{name} (id INTEGER, value INTEGER)")
            con.execute("INSERT INTO iceberg_bronze.bronze.orders VALUES (1, 11), (3, 30), (4, NULL)")
            previous = dict.fromkeys(tables, {"uuid": "same", "snapshot_id": 1})
            current = {**previous, "orders": {"uuid": "same", "snapshot_id": 2}}
            with patch("scope.pinned_sql", return_value="SELECT * FROM (VALUES (1, 10), (2, 20), (4, NULL)) v(id, value)"):
                self.assertEqual(prepare_changed_rows(con, previous, current), {"orders"})
            self.assertEqual(
                con.execute("SELECT * FROM silver_control.orders ORDER BY id, value").fetchall(),
                [(1, 10), (1, 11), (2, 20), (3, 30)],
            )
            self.assertEqual(con.execute("SELECT count(*) FROM silver_control.clients").fetchone()[0], 0)


class PublicationSliceTests(unittest.TestCase):
    def test_empty_source_clears_only_selected_rows(self):
        with duckdb.connect(":memory:") as con:
            con.execute("CREATE TABLE src (id INTEGER, amount INTEGER)")
            con.execute("CREATE TABLE dst (id INTEGER, amount INTEGER)")
            con.execute("INSERT INTO dst VALUES (1, 10), (2, 20)")
            spec = SimpleNamespace(publication={"merge_keys": ("id",)}, columns=[{"name": "id"}, {"name": "amount"}])
            merge_slice(con, "src", "dst", spec, "target.id = 1")
            self.assertEqual(con.execute("SELECT * FROM dst").fetchall(), [(2, 20)])

    def test_retry_updates_existing_row_without_duplication(self):
        with duckdb.connect(":memory:") as con:
            con.execute("CREATE TABLE src AS SELECT 1 AS id, 12 AS amount")
            con.execute("CREATE TABLE dst AS SELECT 1 AS id, 10 AS amount")
            spec = SimpleNamespace(publication={"merge_keys": ("id",)}, columns=[{"name": "id"}, {"name": "amount"}])
            for _ in range(2):
                merge_slice(con, "src", "dst", spec, "target.id = 1")
            self.assertEqual(con.execute("SELECT * FROM dst").fetchall(), [(1, 12)])

    def test_pinned_snapshot_including_empty_boundary(self):
        con = SimpleNamespace(execute=lambda _: SimpleNamespace(fetchone=lambda: ("u", 20)))
        remote = "lake.ns.orders"
        self.assertEqual(
            pinned_sql(con, remote, {"uuid": "u", "snapshot_id": 10}),
            "SELECT * FROM lake.ns.orders AT (VERSION => 10)",
        )
        self.assertEqual(
            pinned_sql(con, remote, {"uuid": "u", "snapshot_id": None}),
            "SELECT * FROM lake.ns.orders WHERE false",
        )
        with self.assertRaises(RuntimeError):
            pinned_sql(con, remote, {"uuid": "other", "snapshot_id": 10})


if __name__ == "__main__":
    unittest.main()
