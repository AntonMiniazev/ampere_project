"""Read a committed generator batch and sample an order from the same day."""

# Run in the generator pod image to keep database credentials out of Airflow.
SAMPLE_COMMAND = """
import json
import os
import sys
from datetime import date
from pathlib import Path
from uuid import UUID

from sqlalchemy import BigInteger, Date, column, create_engine, select, table

from ampere_generator.persistence.batches import BatchLedger
from ampere_generator.settings import DatabaseSettings

day = date.fromisoformat(sys.argv[1])
dataset_id = UUID(os.environ["AMPERE_DATASET_ID"])
settings = DatabaseSettings()
ledger = BatchLedger(control_schema=settings.schema_name, source_schema=settings.schema_name)
orders = table(
    "orders", column("id", BigInteger), column("order_date", Date), schema=settings.schema_name
)
engine = create_engine(
    settings.sqlalchemy_url(),
    isolation_level="REPEATABLE READ",
    connect_args={"connect_timeout": 10},
)
with engine.connect() as connection:
    run_id = os.environ.get("AMPERE_MANUAL_RUN_ID")
    batch = ledger.find(connection, dataset_id, day, run_id) if run_id else None
    if batch is None:
        batch = ledger.find(connection, dataset_id, day)
    if batch is None or batch.business_date != day or batch.status != "completed":
        raise RuntimeError("The requested generation has no completed batch")
    order_id = connection.scalar(
        select(orders.c.id).where(orders.c.order_date == day).order_by(orders.c.id.desc()).limit(1)
    )
Path("/airflow/xcom/return.json").write_text(
    json.dumps({"order_id": order_id, "order_date": day.isoformat(), "batch_id": str(batch.batch_id)}),
    encoding="utf-8",
)
"""
