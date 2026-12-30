from pyspark.sql import SparkSession

from ampere_bronze.main import table_specs
from ampere_bronze_spark_streaming import sink


def test_replay_preserves_update_and_delete_per_order_line(monkeypatch):
    spark = (
        SparkSession.builder.master("local[1]")
        .appName("bronze-streaming-test")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    try:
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

        def capture_changes(session, winners, table, changes):
            assert table.bronze.name == "test_order_product"
            rows.extend(winners.select("order_id", "product_id", "quantity", "_op").collect())

        monkeypatch.setattr(sink, "merge_table", capture_changes)
        table = next(spec for spec in table_specs() if spec.name == "order_product")
        sink.process_batch(events, 0, table)

        assert sorted(tuple(row) for row in rows) == [
            (1, 10, 5, "u"),
            (1, 20, None, "d"),
            (2, 10, 4, "c"),
        ]
    finally:
        spark.stop()
