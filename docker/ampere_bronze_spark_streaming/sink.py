"""Apply a Raw micro-batch to an isolated Bronze table."""

from dataclasses import replace

from pyspark.sql import DataFrame, SparkSession

from ampere_bronze.iceberg import (
    BRONZE_CATALOG,
    Table,
    latest_events,
    merge_table,
    validate_events,
    validate_winners,
)
from tools.contracts.spark_conformance import quote_identifier, validate_spark_table

OWNER = "ampere-bronze-streaming-v1"


def trial_table(table: Table) -> Table:
    """Keep the Raw identity and business contract, changing only the destination."""
    if table.bronze.namespace != "ampere_bronze" or table.bronze.name != table.name:
        raise ValueError("Expected a matching production Bronze contract")
    return replace(table, bronze=replace(table.bronze, name=f"test_{table.name}"))


def provision(spark: SparkSession, table: Table) -> None:
    """Let Lakekeeper allocate an independent location with the v10 Bronze layout."""
    test = trial_table(table)
    spec = test.bronze
    columns = ", ".join(
        f"{quote_identifier(field['name'])} {field['type_text']}" for field in spec.columns
    )
    partitions = ", ".join(
        f"{field['transform']}({quote_identifier(field['source'])})" for field in spec.partition_spec
    )
    if spec.sort_order:
        raise ValueError(f"Unsupported trial sort order for {test.target}")
    partition_by = f"PARTITIONED BY ({partitions})" if partitions else ""
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {test.target} ({columns})
        USING iceberg {partition_by}
        TBLPROPERTIES (
            'format-version' = '{spec.format_version}',
            'write.distribution-mode' = '{spec.write["distribution"]}',
            'ampere.trial' = '{OWNER}'
        )
    """)
    owner = spark.sql(f"SHOW TBLPROPERTIES {test.target} ('ampere.trial')").first()
    if owner is None or owner.value != OWNER:
        raise ValueError(f"Refusing to adopt unrelated table {test.target}")
    validate_spark_table(spark, BRONZE_CATALOG, spec)


def process_batch(events: DataFrame, batch_id: int, table: Table) -> None:
    """Reduce by physical key before the idempotent MERGE, including tombstones."""
    test = trial_table(table)
    print(f"Processing {test.target} batch {batch_id}", flush=True)
    validate_events(events, table)
    winners = latest_events(events, table).persist()
    try:
        validate_winners(winners, table)
        # A key can move between months. Match on the entire key without a date filter.
        merge_table(events.sparkSession, winners, test, changes=None)
    finally:
        winners.unpersist()
