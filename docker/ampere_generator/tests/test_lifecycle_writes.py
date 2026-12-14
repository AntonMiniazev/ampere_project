from dataclasses import replace
from datetime import date, datetime
from decimal import Decimal

import polars as pl
import pytest
from sqlalchemy import create_engine

from ampere_generator.domain.schemas import (
    DELIVERY_TRACKING_INPUT_SCHEMA,
    EXISTING_PAYMENTS_SCHEMA,
    NEW_PAYMENT_PLANS_SCHEMA,
    PAYMENT_DELIVERY_DATES_SCHEMA,
)
from ampere_generator.persistence.writers import apply_lifecycle_mutations
from ampere_generator.simulation.payments import build_payment_changes, payment_mutations
from ampere_generator.simulation.tracking import build_delivery_tracking, delivery_tracking_mutations


def test_lifecycle_writes_keep_assignment_pickup_delivery_and_payment_operations():
    """The database sees inserts and real updates in lifecycle order."""
    day = date(2026, 1, 3)
    arrival, pickup, delivered = (datetime(2026, 1, 3, hour) for hour in (8, 9, 10))
    tracking = pl.DataFrame(
        [(100, 17, arrival, None, arrival, pickup, delivered, None)],
        schema=DELIVERY_TRACKING_INPUT_SCHEMA,
        orient="row",
    )
    deliveries = pl.DataFrame([(100, day)], schema=PAYMENT_DELIVERY_DATES_SCHEMA, orient="row")
    tracking_changes = delivery_tracking_mutations(*build_delivery_tracking(tracking, day=day))
    engine = create_engine("sqlite+pysqlite:///:memory:")
    try:
        with engine.begin() as connection:
            connection.exec_driver_sql(
                "CREATE TABLE delivery_tracking (order_id INTEGER PRIMARY KEY, courier_id INTEGER, status TEXT, "
                "assigned_at DATETIME, picked_up_at DATETIME, delivered_at DATETIME)"
            )
            connection.exec_driver_sql(
                "CREATE TABLE payments (order_id INTEGER PRIMARY KEY, amount NUMERIC(12,4), "
                "method TEXT, payment_status TEXT, payment_date DATE)"
            )
            connection.exec_driver_sql("CREATE TABLE audit (table_name TEXT, operation TEXT)")
            for table_name in ("delivery_tracking", "payments"):
                for operation in ("INSERT", "UPDATE", "DELETE"):
                    connection.exec_driver_sql(
                        f"CREATE TRIGGER audit_{table_name}_{operation} AFTER {operation} ON {table_name} "
                        f"BEGIN INSERT INTO audit VALUES ('{table_name}', '{operation}'); END"
                    )
            connection.exec_driver_sql("INSERT INTO payments VALUES (100, 18.34, 'card', 'unpaid', '2026-01-02')")
            existing = pl.DataFrame(
                [(100, Decimal("18.3400"), "card", "unpaid", date(2026, 1, 2))],
                schema=EXISTING_PAYMENTS_SCHEMA,
                orient="row",
            )
            plans = pl.DataFrame(schema=NEW_PAYMENT_PLANS_SCHEMA)
            payment_changes = payment_mutations(*build_payment_changes(plans, existing, deliveries, day=day))
            apply_lifecycle_mutations(connection, "main", [*tracking_changes, *payment_changes])
            assert connection.exec_driver_sql("SELECT * FROM audit ORDER BY rowid").all() == [
                ("payments", "INSERT"),
                ("delivery_tracking", "INSERT"),
                ("delivery_tracking", "UPDATE"),
                ("delivery_tracking", "UPDATE"),
                ("payments", "UPDATE"),
            ]
            assert connection.exec_driver_sql(
                "SELECT amount, method, payment_status, payment_date FROM payments"
            ).one() == (18.34, "card", "paid", "2026-01-03")
            assert connection.exec_driver_sql(
                "SELECT order_id, status, assigned_at, picked_up_at, delivered_at FROM delivery_tracking"
            ).one() == (
                100,
                "delivered",
                *(
                    value.isoformat(sep=" ", timespec="microseconds")
                    for value in (
                        arrival,
                        pickup,
                        delivered,
                    )
                ),
            )

            # A stale settlement fails and rolls back earlier writes in the call.
            new_assignment = replace(
                tracking_changes[0], rows=tracking_changes[0].rows.with_columns(order_ref=pl.lit(101))
            )
            with pytest.raises(ValueError, match="exactly one current payments row"):
                apply_lifecycle_mutations(connection, "main", [new_assignment, *payment_changes])
            assert connection.exec_driver_sql("SELECT count(*) FROM delivery_tracking").scalar_one() == 1
            assert connection.exec_driver_sql("SELECT count(*) FROM audit").scalar_one() == 5
    finally:
        engine.dispose()
