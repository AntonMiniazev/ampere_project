"""Check Bronze event reduction with a local Spark session and inline rows."""

import pytest
from pyspark.sql import SparkSession

from ampere_bronze import streaming
from ampere_bronze.iceberg import latest_events, validate_events, validate_winners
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


def test_replay_preserves_update_and_delete_per_order_line(spark, monkeypatch):
    events = spark.sql("""
        SELECT * FROM VALUES
            (1, DATE '2026-01-01', 10, 2, 9.50, 'c', 'A', '001'),
            (1, DATE '2026-01-01', 10, 5, 9.50, 'u', 'B', '002'),
            (1, DATE '2026-01-01', 10, 2, 9.50, 'c', 'A', '003'),
            (1, DATE '2026-01-01', 20, 1, 7.00, 'c', 'C', '004'),
            (1, NULL, 20, NULL, NULL, 'd', 'D', '005'),
            (2, DATE '2026-01-01', 10, 4, 8.00, 'c', 'E', '006')
        AS events(order_id, order_date, product_id, quantity, sales_price,
                  _op, _event_id, _source_order)
    """)
    rows = []

    def capture_changes(session, winners, table):
        assert table.name == "order_product"
        rows.extend(winners.select("order_id", "product_id", "quantity", "_op").collect())

    monkeypatch.setattr(streaming, "merge_table", capture_changes)
    table = next(spec for spec in table_specs() if spec.name == "order_product")
    streaming.process_batch(events, 0, table=table)

    assert sorted(tuple(row) for row in rows) == [
        (1, 10, 5, "u"),
        (1, 20, None, "d"),
        (2, 10, 4, "c"),
    ]
