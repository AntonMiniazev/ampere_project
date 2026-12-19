"""Tests for contract-driven Spark Connect Iceberg catalog initialization."""

from __future__ import annotations

import importlib.util
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch


ROOT = Path(__file__).resolve().parents[1]
APP_DIR = ROOT / "docker/spark/connect_client/app"
sys.path.insert(0, str(APP_DIR))

SPEC = importlib.util.spec_from_file_location(
    "initialize_iceberg_catalog",
    APP_DIR / "initialize_iceberg_catalog.py",
)
assert SPEC and SPEC.loader
initialize_catalog = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(initialize_catalog)


class CatalogInitTests(unittest.TestCase):
    def test_v7_order_zone_columns_follow_existing_columns_for_additive_evolution(self) -> None:
        contract = initialize_catalog.load_contract()
        expected_suffix = ("order_zone_id", "preferred_zone_id_at_order")

        for layer, name in (
            ("raw", "orders"),
            ("bronze", "orders"),
            ("silver", "fact_orders"),
        ):
            with self.subTest(layer=layer, name=name):
                self.assertEqual(contract.table(layer, name).column_names[-2:], expected_suffix)

    def test_table_ddl_preserves_bronze_month_partition_and_sort_order(self) -> None:
        contract = initialize_catalog.load_contract()
        table = contract.table("bronze", "delivery_tracking")
        spark = MagicMock()

        with patch.object(initialize_catalog, "validate_spark_table"):
            initialize_catalog._create_table(spark, contract, table)

        statements = [call.args[0] for call in spark.sql.call_args_list]
        create = next(statement for statement in statements if "CREATE TABLE" in statement)
        self.assertIn("PARTITIONED BY (months(`status_datetime`))", create)
        self.assertIn("'format-version' = '2'", create)
        self.assertIn("write.target-file-size-bytes", create)
        self.assertIn(
            "ALTER TABLE `iceberg_bronze`.`bronze`.`delivery_tracking` "
            "WRITE ORDERED BY `status_datetime` ASC",
            statements,
        )

    def test_existing_bronze_table_adds_only_missing_lineage_columns(self) -> None:
        contract = initialize_catalog.load_contract()
        table = contract.table("bronze", "delivery_tracking")
        spark = MagicMock()
        spark.table.return_value.schema.fields = [
            SimpleNamespace(name="id", dataType=SimpleNamespace(simpleString=lambda: "int")),
            SimpleNamespace(name="order_id", dataType=SimpleNamespace(simpleString=lambda: "int")),
        ]

        initialize_catalog._evolve_bronze_lineage_columns(
            spark, "`iceberg_bronze`.`bronze`.`delivery_tracking`", table
        )

        statement = spark.sql.call_args.args[0]
        self.assertIn("ADD COLUMNS", statement)
        self.assertIn("`_dataset_id` string", statement)
        self.assertIn("`_source_row_id` string", statement)
        self.assertIn("`_source_batch_sequence` bigint", statement)
        self.assertIn("`_source_change_id` bigint", statement)

    def test_bronze_lineage_migration_rejects_wrong_existing_type(self) -> None:
        contract = initialize_catalog.load_contract()
        table = contract.table("bronze", "delivery_tracking")
        spark = MagicMock()
        spark.table.return_value.schema.fields = [
            SimpleNamespace(
                name="_dataset_id",
                dataType=SimpleNamespace(simpleString=lambda: "int"),
            )
        ]

        with self.assertRaisesRegex(ValueError, "lineage column _dataset_id has type int"):
            initialize_catalog._evolve_bronze_lineage_columns(
                spark, "`iceberg_bronze`.`bronze`.`delivery_tracking`", table
            )

    def test_v7_order_zone_migration_adds_nullable_columns(self) -> None:
        contract = initialize_catalog.load_contract()
        table = contract.table("silver", "fact_orders")
        spark = MagicMock()
        spark.table.return_value.schema.fields = [
            SimpleNamespace(
                name="order_id",
                dataType=SimpleNamespace(simpleString=lambda: "int"),
            )
        ]

        initialize_catalog._evolve_order_zone_columns(
            spark, "`iceberg_silver`.`silver`.`fact_orders`", table
        )

        statement = spark.sql.call_args.args[0]
        self.assertIn("ADD COLUMNS", statement)
        self.assertIn("`order_zone_id` int", statement)
        self.assertIn("`preferred_zone_id_at_order` int", statement)

    def test_v7_order_zone_migration_rejects_wrong_existing_type(self) -> None:
        contract = initialize_catalog.load_contract()
        table = contract.table("raw", "orders")
        spark = MagicMock()
        spark.table.return_value.schema.fields = [
            SimpleNamespace(
                name="order_zone_id",
                dataType=SimpleNamespace(simpleString=lambda: "string"),
            )
        ]

        with self.assertRaisesRegex(ValueError, "order_zone_id has type string"):
            initialize_catalog._evolve_order_zone_columns(
                spark, "`iceberg_raw`.`raw`.`orders`", table
            )

    def test_initialize_uses_existing_spark_connect_session(self) -> None:
        session = MagicMock()
        builder = MagicMock()
        builder.remote.return_value.appName.return_value.getOrCreate.return_value = session
        contract = initialize_catalog.load_contract()

        with (
            patch.object(initialize_catalog, "SparkSession") as spark_session,
            patch.object(initialize_catalog, "load_contract", return_value=contract),
            patch.object(initialize_catalog, "_create_table") as create_table,
        ):
            spark_session.builder = builder
            initialize_catalog.initialize("sc://spark-connect.test:15002")

        builder.remote.assert_called_once_with("sc://spark-connect.test:15002")
        self.assertEqual(create_table.call_count, 59)
        self.assertNotIn("ampere_raw", {call.args[2].layer for call in create_table.call_args_list})
        session.stop.assert_called_once_with()

    def test_parallel_raw_requires_explicit_selection(self) -> None:
        with (
            patch.object(initialize_catalog, "SparkSession"),
            patch.object(initialize_catalog, "_create_table") as create_table,
        ):
            initialize_catalog.initialize("sc://spark-connect.test:15002", layers=("ampere_raw",))
        self.assertEqual(create_table.call_count, 16)
        self.assertEqual({call.args[2].layer for call in create_table.call_args_list}, {"ampere_raw"})
        self.assertEqual(initialize_catalog._catalog_name("ampere_raw"), "iceberg_ampere_raw")


if __name__ == "__main__":
    unittest.main()
