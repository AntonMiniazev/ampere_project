"""Compact Ampere downstream data files while retaining publication snapshots."""

import logging

from pyspark.sql import SparkSession

from ampere_bronze.iceberg import identifier
from tools.contracts.ampere_contract import ResolvedTable, load_contract
from tools.contracts.spark_conformance import quote_identifier

logger = logging.getLogger("ampere_bronze")
CATALOGS = {
    "ampere_bronze": "iceberg_ampere_bronze",
    "ampere_silver": "iceberg_ampere_silver",
    "ampere_gold": "iceberg_ampere_gold",
}


def eligible(spark: SparkSession, catalog: str, table: ResolvedTable, minimum: int) -> bool:
    """Check file-group thresholds using the Iceberg data-files metadata."""
    target = identifier(catalog, table)
    grouping = "spec_id, partition" if table.partition_spec else "spec_id"
    query = (
        f"SELECT count(*) FROM {target}.data_files "
        f"GROUP BY {grouping} HAVING count(*) >= {minimum} LIMIT 1"
    )
    return spark.sql(query).first() is not None


def compact(spark: SparkSession) -> None:
    """Binpack eligible contract tables one bounded file group at a time."""
    contract = load_contract()
    for layer, catalog in CATALOGS.items():
        for table in contract.layer_tables(layer):
            if table.maintenance.get("data_compaction") != "conditional_binpack":
                continue
            minimum = int(table.maintenance.get("min_input_files", 5))
            if not eligible(spark, catalog, table, minimum):
                continue

            options = {
                "min-input-files": minimum,
                "target-file-size-bytes": int(table.write.get("target_file_size_bytes", 64 * 1024**2)),
                "max-file-group-size-bytes": 512 * 1024**2,
                "max-concurrent-file-group-rewrites": 1,
            }
            if table.maintenance.get("delete_files") == "rewrite_on_threshold":
                options["delete-file-threshold"] = int(table.maintenance["delete_file_count_threshold"])
            options_sql = ", ".join(f"'{key}', '{value}'" for key, value in options.items())
            result = spark.sql(
                f"CALL {quote_identifier(catalog)}.system.rewrite_data_files("
                f"table => '{table.namespace}.{table.name}', strategy => 'binpack', "
                f"options => map({options_sql}))"
            ).first()
            logger.info("Iceberg compaction table=%s.%s result=%s", layer, table.name, result)
