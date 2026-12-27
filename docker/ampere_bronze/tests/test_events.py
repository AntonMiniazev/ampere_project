"""Check Bronze event reduction with a local Spark session and inline rows."""

import pytest
from pyspark.sql import SparkSession

from ampere_bronze.iceberg import latest_events, month_predicate, validate_events, validate_winners
from ampere_bronze.main import table_specs


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("ampere-bronze-test")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_tombstone_wins_and_replayed_event_keeps_original_order(spark):
    stores = table_specs()[0]
    events = spark.sql("""
        SELECT * FROM VALUES
            (1, 'X', 'Shop', 'r', 'first', '00001'),
            (1, NULL, NULL, 'd', 'removed', '00002'),
            (1, 'X', 'Shop', 'r', 'first', '00003'),
            (2, 'Y', 'New', 'c', 'new', '00001')
        AS events(id, city, store_name, _op, _event_id, _source_order)
        """)
    validate_events(events, stores)
    winners = latest_events(events, stores)
    validate_winners(winners, stores)
    assert [(row.id, row._op) for row in winners.orderBy("id").collect()] == [(1, "d"), (2, "c")]


def test_conflicting_winners_fail_before_publication(spark):
    stores = table_specs()[0]
    events = spark.sql("""
        SELECT * FROM VALUES
            (1, 'X', 'Shop', 'u', 'first', '00002'),
            (1, 'Y', 'Shop', 'u', 'second', '00002')
        AS events(id, city, store_name, _op, _event_id, _source_order)
        """)
    with pytest.raises(ValueError, match="Conflicting winning Raw events"):
        validate_winners(latest_events(events, stores), stores)


def test_moving_payment_month_restricts_merge_to_both_months(spark):
    payments = next(table for table in table_specs() if table.name == "payments")
    images = spark.sql("""
        SELECT * FROM VALUES (DATE '2026-01-31', 'old'), (DATE '2026-02-01', 'new')
        AS images(payment_date, _side)
        """)
    sql = month_predicate(images, payments)
    assert "target.`payment_date`" in sql
    assert "DATE '2026-01-01'" in sql
    assert "DATE '2026-02-01'" in sql
