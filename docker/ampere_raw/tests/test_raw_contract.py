"""Verify the parallel Raw contract and explicit Iceberg catalog selection."""

import unittest

from docker.ampere_bootstrap.model.cdc_tables import TABLES
from tools.contracts.ampere_contract import load_contract


class RawContractTests(unittest.TestCase):
    def test_parallel_raw_keeps_source_keys_separate_from_event_identity(self) -> None:
        contract = load_contract()
        tables = contract.layer_tables("ampere_raw")
        self.assertEqual(len(tables), 16)
        self.assertEqual(
            contract.layer_inventory,
            {"ampere_raw": 16, "ampere_bronze": 16, "ampere_silver": 18, "ampere_gold": 8, "total": 58},
        )
        captured = {t.name for t in tables if t.ingestion["kind"] == "wal_cdc"}
        self.assertEqual(captured, set(TABLES))
        for name in ("assortment", "delivery_costing"):
            self.assertEqual(contract.table("ampere_raw", name).ingestion["kind"], "dictionary_snapshot")
        for table in tables:
            self.assertEqual(table.column_names[-3:], ("_op", "_event_id", "_source_order"))
            self.assertNotIn("_batch_sequence", table.column_names)
        costing = contract.table("ampere_raw", "costing")
        self.assertEqual(costing.ingestion["entity_keys"], ("product_id", "store_id", "valid_from"))
        self.assertEqual(costing.ingestion["kind"], "wal_cdc")
        self.assertEqual(contract.table("ampere_raw", "stores").ingestion["kind"], "dictionary_snapshot")
