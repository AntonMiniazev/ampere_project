"""Test generation and retry behavior on disposable PostgreSQL.

Set AMPERE_GENERATOR_TEST_DATABASE_URL to a disposable server and make the
bootstrap package importable. The fixtures create and remove their own test
databases.
"""

import os
import re
import subprocess
import sys
from contextlib import ExitStack, contextmanager
from dataclasses import replace
from datetime import date, datetime, timedelta
from decimal import Decimal
from unittest.mock import Mock
from uuid import uuid4

import polars as pl
import pytest
import yaml
from sqlalchemy import create_engine, func, inspect, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError

from ampere_generator import runner
from ampere_generator.config import (
    BasketConfig,
    ClientsConfig,
    ExecutionConfig,
    GeneratorConfig,
    OrderRoutingConfig,
    OrdersConfig,
    WeightedIds,
    load_config,
    load_runtime_policy,
)
from ampere_generator.domain.changes import Mutation, Operation
from ampere_generator.domain.models import ChunkSpec, ReferenceAllocator, RunSpec
from ampere_generator.domain.schemas import COURIER_CALENDAR_SCHEMA, PAYMENT_UPDATES_SCHEMA
from ampere_generator.persistence.batches import BatchLedger
from ampere_generator.persistence.readers import load_store_day_snapshot
from ampere_generator.persistence.writers import WriteReferences, apply_store_day
from ampere_generator.runner import resolve_range_plan, run_backfill, run_business_day, run_daily
from ampere_generator.simulation.orders import simulate_store_day
from ampere_generator.utils.random import make_store_day_streams

SOURCE_TABLES = ("clients", "orders", "order_product", "order_status_history", "delivery_tracking", "payments")

SIMULATION_OPTIONS = {
    "arrival_start_hour": 8,
    "arrival_end_hour": 12,
    "shift_start_hour": 8,
    "shift_end_hour": 20,
    "basket_chunk_size": 4,
    "packing_seconds": 600,
    "service_seconds": 1_200,
    "payment_method": "card",
    "settlement_delay_days": 1,
}


@pytest.fixture
def postgres_source_factory():
    """Provision the v2 schema in a fresh disposable PostgreSQL database."""
    url = os.environ.get("AMPERE_GENERATOR_TEST_DATABASE_URL")
    if not url:
        pytest.skip("Set AMPERE_GENERATOR_TEST_DATABASE_URL to a disposable PostgreSQL database")
    pytest.importorskip("ampere_bootstrap")
    from ampere_bootstrap.config import load_policy
    from ampere_bootstrap.persistence.bootstrap import PostgresBootstrap

    @contextmanager
    def open_source(*, first_date=None, client_count=100, courier_count=50, delivery_type_weights=None):
        schema = "ampere_source"
        database = f"ampere_generator_test_{uuid4().hex}"
        admin = create_engine(url, isolation_level="AUTOCOMMIT")
        engine = create_engine(make_url(url).set(database=database))
        created = False
        try:
            with admin.connect() as connection:
                connection.exec_driver_sql(f"CREATE DATABASE {database}")
            created = True
            overrides = {"n_of_init_clients": client_count, "n_delivery_resource": courier_count}
            if first_date is not None:
                overrides["project_start_date"] = first_date
            if delivery_type_weights is not None:
                overrides["delivery_type_weights"] = delivery_type_weights
            policy = load_policy(overrides=overrides)
            assert PostgresBootstrap(engine).run(schema, policy).created
            yield engine, schema
        finally:
            engine.dispose()
            try:
                if created:
                    with admin.connect() as connection:
                        connection.exec_driver_sql(f"DROP DATABASE {database}")
            finally:
                admin.dispose()

    with ExitStack() as stack:
        yield lambda **options: stack.enter_context(open_source(**options))


@pytest.fixture
def postgres_source(postgres_source_factory):
    return postgres_source_factory()


@pytest.fixture
def generation_policy():
    config = GeneratorConfig(
        clients=ClientsConfig(churn_rates=(0.25, 0.25), acquisition_rates=(0.25, 0.25)),
        orders=OrdersConfig(weekly_rate=6.0, min_orders=4, max_orders=7),
        basket=load_config().basket,
    )
    routing = OrderRoutingConfig(
        sources=WeightedIds(ids=(1,), weights=(1.0,)),
        delivery_types=WeightedIds(ids=(1,), weights=(1.0,)),
    )
    return config, routing


def test_postgres_business_day_reloads_and_settles_original_payment(postgres_source, generation_policy):
    """Reload the exact persisted IDs and amounts on a fresh connection."""
    engine, schema = postgres_source
    config, routing = generation_policy
    day = date(2026, 1, 4)
    next_day = date(2026, 1, 5)
    run_options = {
        "arrival_start_hour": 8,
        "arrival_end_hour": 12,
        "shift_start_hour": 8,
        "shift_end_hour": 20,
        "basket_chunk_size": 4,
        "packing_seconds": 600,
        "service_seconds": 1200,
        "payment_method": "card",
        "settlement_delay_days": 1,
        "batch_size": 4,
    }
    captured = set()

    def validate_capture(change):
        assert change.rows
        captured.add(change.table)

    with engine.begin() as connection:
        # Reproduce an existing v2 source bootstrapped before On delivery.
        connection.exec_driver_sql(f"UPDATE {schema}.order_statuses SET order_status = 'Other' WHERE id = 3")
        first = run_business_day(
            connection,
            schema,
            day,
            config,
            routing,
            42,
            lambda: "First-day Client",
            capture=validate_capture,
            **run_options,
        )
        assert first.stores_visited > 1
        assert captured == set(SOURCE_TABLES)
        assert first.orders_inserted == connection.scalar(text(f"SELECT count(*) FROM {schema}.orders"))
        payment = connection.execute(
            text(
                f"SELECT p.order_id, o.store_id, p.amount, p.method, p.payment_status, p.payment_date"
                f" FROM {schema}.payments p JOIN {schema}.orders o ON p.order_id = o.id"
                f" JOIN {schema}.clients c ON o.client_id = c.id"
                f" JOIN {schema}.delivery_tracking t ON p.order_id = t.order_id"
                " WHERE t.status = 'delivered' AND c.registration_date = :day ORDER BY p.order_id LIMIT 1"
            ),
            {"day": day},
        ).one()
        assert payment.order_id > 0 and isinstance(payment.amount, Decimal)
        assert (payment.method, payment.payment_status, payment.payment_date) == ("card", "unpaid", next_day)
        timeline = connection.execute(
            text(f"""
                SELECT t.assigned_at, t.picked_up_at, t.delivered_at,
                       packing.status_datetime AS packing_at,
                       delivered.status_datetime AS delivered_status_at,
                       transit.status_datetime AS transit_status_at
                FROM {schema}.delivery_tracking AS t
                JOIN {schema}.order_status_history AS packing
                    ON packing.order_id = t.order_id AND packing.order_status_id = 2
                JOIN {schema}.order_status_history AS delivered
                    ON delivered.order_id = t.order_id AND delivered.order_status_id = 4
                JOIN {schema}.order_status_history AS transit
                    ON transit.order_id = t.order_id
                JOIN {schema}.order_statuses AS status
                    ON status.id = transit.order_status_id AND status.order_status = 'On delivery'
                WHERE t.order_id = :id
            """),
            {"id": payment.order_id},
        ).one()
        assert timeline.packing_at <= timeline.assigned_at
        assert timeline.packing_at + timedelta(seconds=run_options["packing_seconds"]) <= timeline.picked_up_at
        assert timeline.picked_up_at == timeline.transit_status_at
        assert timedelta(minutes=2) <= timeline.picked_up_at - timeline.assigned_at <= timedelta(minutes=8)
        assert timedelta(minutes=15) <= timeline.delivered_at - timeline.assigned_at <= timedelta(minutes=45)
        assert timeline.picked_up_at < timeline.delivered_at == timeline.delivered_status_at

    engine.dispose()
    with engine.begin() as connection:
        snapshot = load_store_day_snapshot(connection, schema, next_day)
        pending = snapshot.states[payment.store_id].pending_payments.filter(pl.col("order_ref") == payment.order_id)
        assert pending.select("order_ref", "amount", "delivered_on").row(0) == (payment.order_id, payment.amount, day)
        second = run_business_day(
            connection, schema, next_day, config, routing, 42, lambda: "Second-day Client", **run_options
        )
        assert second.stores_visited == first.stores_visited

    with engine.connect() as connection:
        settled = connection.execute(
            text(f"SELECT amount, method, payment_status, payment_date FROM {schema}.payments WHERE order_id = :id"),
            {"id": payment.order_id},
        ).one()
        assert settled == (payment.amount, payment.method, "paid", next_day)


def test_postgres_writer_captures_defaults_precision_and_lifecycle_images(postgres_source, generation_policy):
    """Capture stored values and intermediate tracking states."""
    engine, schema = postgres_source
    config, routing = generation_policy
    day = date(2026, 1, 4)
    next_day = date(2026, 1, 5)
    with engine.begin() as connection:
        snapshot = load_store_day_snapshot(connection, schema, day)
        state = next(state for state in snapshot.states.values() if (state.couriers["delivery_type_id"] == 1).any())
        default_zone = state.store.zone_ids[0]
        connection.exec_driver_sql(
            f"ALTER TABLE {schema}.orders ALTER COLUMN preferred_zone_id_at_order SET DEFAULT {default_zone:d}"
        )
        shift_start, shift_end = (datetime(2026, 1, 4, hour) for hour in (8, 20))
        calendar = pl.DataFrame(
            [(courier_id, shift_start, shift_start, shift_end) for courier_id in state.couriers["courier_id"]],
            schema=COURIER_CALENDAR_SCHEMA,
            orient="row",
        )
        day_result = simulate_store_day(
            replace(state, courier_calendar=calendar),
            day,
            config,
            routing,
            make_store_day_streams(42, day, state.store.id),
            ReferenceAllocator(),
            lambda: "Captured Client",
            arrival_start_hour=8,
            arrival_end_hour=12,
            basket_chunk_size=4,
            packing_seconds=600,
            service_seconds=1200,
            status_ids=snapshot.status_ids,
            payment_method="card",
            settlement_delay_days=1,
        )
        created = snapshot.status_ids["created"]
        mutations = tuple(
            replace(
                mutation,
                rows=mutation.rows.with_columns(
                    pl.when(pl.col("order_status_id") == created)
                    .then(pl.col("status_datetime") + timedelta(microseconds=12_345))
                    .otherwise(pl.col("status_datetime"))
                    .alias("status_datetime")
                ),
            )
            if mutation.table == "order_status_history"
            else mutation
            for mutation in day_result.mutations
        )
        written = []
        refs = apply_store_day(
            connection,
            schema,
            replace(day_result, mutations=mutations),
            WriteReferences(),
            batch_size=2,
            capture=written.append,
        )
        delivered = next(
            row
            for chunk in written
            if chunk.table == "delivery_tracking"
            for row in chunk.rows
            if row["status"] == "delivered"
        )
        order_id = delivered["order_id"]
        assert order_id in refs.order_ids.values()

        def rows_for_order(table_name, id_column="order_id"):
            return [
                row
                for chunk in written
                if chunk.table == table_name
                for row in chunk.rows
                if row[id_column] == order_id
            ]

        def read_rows(table_name, id_column="order_id"):
            return [
                dict(row)
                for row in connection.execute(
                    text(f"SELECT * FROM {schema}.{table_name} WHERE {id_column} = :id"), {"id": order_id}
                ).mappings()
            ]

        (order,) = rows_for_order("orders", "id")
        assert [order] == read_rows("orders", "id")
        assert order["preferred_zone_id_at_order"] == default_zone
        assert isinstance(order["total_amount"], Decimal)
        assert sorted(rows_for_order("order_product"), key=lambda row: row["product_id"]) == sorted(
            read_rows("order_product"), key=lambda row: row["product_id"]
        )
        created_image = next(row for row in rows_for_order("order_status_history") if row["order_status_id"] == created)
        assert created_image["status_datetime"].microsecond == 10_000
        assert created_image in read_rows("order_status_history")

        assigned, picked_up, final = rows_for_order("delivery_tracking")
        assert [row["status"] for row in (assigned, picked_up, final)] == ["assigned", "picked_up", "delivered"]
        assert assigned["picked_up_at"] is None and assigned["delivered_at"] is None
        assert picked_up["picked_up_at"] == final["picked_up_at"] and picked_up["delivered_at"] is None
        assert [final] == read_rows("delivery_tracking")
        churn = next(
            chunk.rows[0] for chunk in written if chunk.table == "clients" and chunk.operation == Operation.UPDATE
        )
        assert churn["churned"] and churn["updated_at"] == day and churn["fullname"]

        (unpaid,) = rows_for_order("payments")
        settlement = pl.DataFrame([(order_id, "paid", next_day)], schema=PAYMENT_UPDATES_SCHEMA, orient="row")
        next_result = replace(
            day_result, business_date=next_day, mutations=(Mutation("payments", Operation.UPDATE, settlement),)
        )
        apply_store_day(connection, schema, next_result, refs, batch_size=2, capture=written.append)
        _, paid = rows_for_order("payments")
        assert paid == unpaid | {"payment_status": "paid", "payment_date": next_day}
        assert [paid] == read_rows("payments")


@pytest.fixture
def registered_day_factory(postgres_source_factory, generation_policy):
    """Provide a disposable database with a registered generator dataset."""
    @contextmanager
    def open_registered_day(
        *,
        first_date=None,
        client_count=100,
        courier_count=50,
        delivery_type_weights=None,
        batch_size=4,
    ):
        engine, schema = postgres_source_factory(
            first_date=first_date,
            client_count=client_count,
            courier_count=courier_count,
            delivery_type_weights=delivery_type_weights,
        )
        config, routing = generation_policy
        ledger = BatchLedger(schema, schema)
        dataset_id = uuid4()
        day = first_date or date(2026, 1, 4)
        with engine.begin() as connection:
            ledger.metadata.create_all(connection)
            connection.execute(
                ledger.datasets.insert().values(
                    dataset_id=dataset_id,
                    source_schema=schema,
                    project_start_date=day,
                )
            )

        def run(
            *,
            business_date=day,
            seed=42,
            generator_config=config,
            request_id=None,
            manual_run_id=None,
            arrival_end_hour=12,
            spec=None,
            runtime_policy=None,
        ):
            options = {
                "policy_fingerprint": f"test-policy-v1-arrivals-{arrival_end_hour}",
                "contract_version": 100,
                "run_options": {
                    **SIMULATION_OPTIONS,
                    "arrival_end_hour": arrival_end_hour,
                    "batch_size": batch_size,
                },
            }

            def name_factory():
                return "Generated Client"

            selected_routing = routing
            if runtime_policy is not None:
                shared = runtime_policy.runner_arguments()
                generator_config = shared["config"]
                selected_routing = shared["routing"]
                options.update(policy_fingerprint=shared["policy_fingerprint"], run_options=shared["run_options"])
            if spec is not None:
                return run_backfill(
                    engine, ledger, dataset_id, spec, generator_config, selected_routing, name_factory, **options
                )
            return run_daily(
                engine,
                ledger,
                dataset_id,
                business_date,
                generator_config,
                selected_routing,
                seed,
                name_factory,
                request_id=request_id,
                manual_run_id=manual_run_id,
                **options,
            )

        yield engine, ledger, dataset_id, day, run

    with ExitStack() as stack:
        yield lambda **options: stack.enter_context(open_registered_day(**options))


@pytest.fixture
def registered_day(registered_day_factory):
    return registered_day_factory()


def test_daily_rolls_back_source_and_ledger_on_a_database_error(registered_day, monkeypatch):
    """Roll back source writes when ledger completion fails."""
    engine, ledger, dataset_id, day, run = registered_day
    complete = ledger.complete

    def fail(connection, batch, *, inflation_evaluated):
        complete(connection, batch, inflation_evaluated=inflation_evaluated)
        connection.exec_driver_sql("SELECT 1 / 0")

    with monkeypatch.context() as patch:
        patch.setattr(ledger, "complete", fail)
        with pytest.raises(DBAPIError, match="division by zero"):
            run()

    with engine.connect() as connection:
        assert ledger.find(connection, dataset_id, day) is None
        assert connection.scalar(text(f"SELECT count(*) FROM {ledger.source_schema}.orders")) == 0
        assert connection.scalar(text(f"SELECT count(*) FROM {ledger.source_schema}.clients")) == 100
    assert run().status == "completed"


def test_daily_retry_returns_original_batch(registered_day):
    """Retry accepts ledgers that still contain old staging columns."""
    engine, ledger, dataset_id, day, run = registered_day
    schema = ledger.source_schema
    with engine.begin() as connection:
        connection.exec_driver_sql(f"ALTER TABLE {schema}.datasets ADD COLUMN staging_bucket text")
        connection.exec_driver_sql(f"ALTER TABLE {schema}.batches ADD COLUMN manifest_key text")
        connection.exec_driver_sql(f"UPDATE {schema}.datasets SET staging_bucket = 'retired-bucket'")

    with pytest.raises(ValueError, match="Expected next business date"):
        run(business_date=day + timedelta(days=1))

    batch = run()
    with engine.begin() as connection:
        connection.exec_driver_sql(f"UPDATE {schema}.batches SET manifest_key = 'previous-stage-key'")
        assert ledger.find(connection, dataset_id, day) == batch
        orders = connection.scalar(text(f"SELECT count(*) FROM {ledger.source_schema}.orders"))
        assert not inspect(connection).has_table("batch_table_counts", schema=schema)
    assert batch.status == "completed" and batch.batch_sequence == 1
    assert orders > 0
    assert not batch.inflation_evaluated
    with pytest.raises(ValueError, match="does not match the requested seed"):
        run(seed=43)
    assert run() == batch
    with engine.connect() as connection:
        assert connection.scalar(text(f"SELECT count(*) FROM {ledger.source_schema}.orders")) == orders
        assert connection.scalar(select(func.count()).select_from(ledger.batches)) == 1


@pytest.mark.parametrize("first_run", [None, "manual__first"])
def test_manual_runs_add_orders_once_per_run(registered_day, first_run):
    """A new trigger adds orders under the same policy, even after a full day."""
    engine, ledger, dataset_id, day, run = registered_day

    def order_ids():
        with engine.connect() as connection:
            return set(connection.scalars(text(f"SELECT id FROM {ledger.source_schema}.orders")))

    original = run(manual_run_id=first_run)
    previous = order_ids()
    assert previous
    for run_id in ("manual__second", "manual__third"):
        extra = run(manual_run_id=run_id)
        assert extra.request_id == run_id
        assert previous < order_ids()
        previous = order_ids()
        assert run(manual_run_id=run_id) == extra
        assert run(manual_run_id=first_run) == run() == original
        assert order_ids() == previous
    assert run(business_date=day + timedelta(days=1)).batch_sequence == 4


def test_supplemental_request_resumes_after_committed_work_and_retries(registered_day):
    """Commit separate batches on one date without replaying the first."""
    engine, ledger, dataset_id, day, run = registered_day
    schema = ledger.source_schema
    scheduled = run()
    with engine.connect() as connection:
        original_orders = set(connection.execute(text(f"SELECT * FROM {schema}.orders")))
        original_statuses = set(connection.execute(text(f"SELECT * FROM {schema}.order_status_history")))
        snapshot = load_store_day_snapshot(connection, schema, day, supplemental=True)
        assert snapshot.resume_at_by_store
        assert any(state.pending_payments["delivered_on"].is_not_null().any() for state in snapshot.states.values())

    supplemental = run(request_id="extra-jan-4", arrival_end_hour=18)
    assert supplemental.request_id == "extra-jan-4"
    assert supplemental.batch_id != scheduled.batch_id
    assert supplemental.batch_sequence == scheduled.batch_sequence + 1
    with engine.connect() as connection:
        assert ledger.find(connection, dataset_id, day) == scheduled
        updated_orders = set(connection.execute(text(f"SELECT * FROM {schema}.orders")))
        assert original_orders < updated_orders
        assert original_statuses.issubset(connection.execute(text(f"SELECT * FROM {schema}.order_status_history")))
        total = len(updated_orders)

    new_ids = {row.id for row in updated_orders - original_orders}
    with engine.connect() as connection:
        status_events = connection.execute(
            text(f"SELECT h.order_id, o.store_id, h.status_datetime FROM {schema}.order_status_history h "
                 f"JOIN {schema}.orders o ON o.id = h.order_id")
        ).all()
    new_events = [row for row in status_events if row.order_id in new_ids]
    assert {row.order_id for row in new_events} == new_ids
    for row in new_events:
        if row.store_id in snapshot.resume_at_by_store:
            assert row.status_datetime >= snapshot.resume_at_by_store[row.store_id]

    assert run(request_id="extra-jan-4", arrival_end_hour=18) == supplemental
    with engine.connect() as connection:
        assert connection.scalar(text(f"SELECT count(*) FROM {schema}.orders")) == total

    next_day = day + timedelta(days=1)
    canonical_next = run(business_date=next_day)
    assert canonical_next.batch_sequence == supplemental.batch_sequence + 1
    with pytest.raises(ValueError, match="latest completed business date"):
        run(request_id="new-historical-request")
    with pytest.raises(ValueError, match="different business date"):
        run(business_date=next_day, request_id="extra-jan-4", arrival_end_hour=18)


def test_range_plan_resumes_after_canonical_date_and_preserves_supplemental_batches(registered_day):
    """Resume on the next date and retain committed batch order."""
    engine, ledger, dataset_id, day, run = registered_day
    scheduled = run()
    supplemental = run(request_id="extra-range-start", seed=43, arrival_end_hour=18)
    options = {
        "policy_fingerprint": "test-policy-v1-arrivals-12",
        "contract_version": 100,
    }
    next_day = day + timedelta(days=1)
    end = date(2026, 2, 2)
    spec = RunSpec(day, end)
    plan = resolve_range_plan(engine, ledger, dataset_id, spec, **options)

    assert plan.spec == spec
    assert plan.root_seed == scheduled.scenario_seed == 42
    assert plan.completed_batches == (scheduled, supplemental)
    assert plan.ledger_head == supplemental
    assert plan.chunks == (ChunkSpec(next_day, date(2026, 1, 31)), ChunkSpec(date(2026, 2, 1), end))
    finished = resolve_range_plan(engine, ledger, dataset_id, RunSpec(day, day, seed=42), **options)
    assert finished.chunks == ()
    assert finished.completed_batches == plan.completed_batches
    with pytest.raises(ValueError, match="does not match the requested seed, policy, or contract"):
        resolve_range_plan(engine, ledger, dataset_id, spec, **(options | {"policy_fingerprint": "changed"}))
    with pytest.raises(ValueError, match="skips the next expected canonical date"):
        resolve_range_plan(engine, ledger, dataset_id, RunSpec(day + timedelta(days=2), end), **options)
    with engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(ledger.batches)) == 2


def _normalized_period_facts(engine, schema):
    with engine.connect() as connection:
        order_ranks = f"WITH ranked AS (SELECT row_number() OVER (ORDER BY id) AS ref, o.* FROM {schema}.orders o) "
        orders = connection.execute(
            text(
                order_ranks + " , clients AS (SELECT row_number() OVER (ORDER BY id) AS ref, id "
                f"FROM {schema}.clients) SELECT o.ref, c.ref, o.store_id, o.order_date, o.total_amount, o.delivery_type_id "
                "FROM ranked o JOIN clients c ON o.client_id = c.id ORDER BY o.ref"
            )
        ).all()
        statuses = connection.execute(
            text(
                order_ranks
                + f"SELECT o.ref, h.order_status_id, h.status_datetime FROM {schema}.order_status_history h "
                "JOIN ranked o ON h.order_id = o.id ORDER BY o.ref, h.order_status_id"
            )
        ).all()
        payments = connection.execute(
            text(
                order_ranks
                + f"SELECT o.ref, p.amount, p.method, p.payment_status, p.payment_date FROM {schema}.payments p "
                "JOIN ranked o ON p.order_id = o.id ORDER BY o.ref"
            )
        ).all()
        return orders, statuses, payments


def _observe_buffering(monkeypatch):
    simulate = runner._simulate_snapshot_day
    complete = BatchLedger.complete
    timeline = []
    sizes = {}

    def observed_simulation(day, *args, **kwargs):
        timeline.append(("simulate", day))
        sizes[day] = 0
        for result in simulate(day, *args, **kwargs):
            sizes[day] += sum(mutation.rows.estimated_size() for mutation in result.mutations)
            yield result
        timeline.append(("simulated", day))

    def observed_completion(ledger, connection, batch, **kwargs):
        timeline.append(("written", batch.business_date))
        return complete(ledger, connection, batch, **kwargs)

    monkeypatch.setattr(runner, "_simulate_snapshot_day", observed_simulation)
    monkeypatch.setattr(BatchLedger, "complete", observed_completion)
    return timeline, sizes


def test_backfill_period_loads_once_and_matches_two_daily_runs(registered_day_factory, generation_policy, monkeypatch):
    """Match committed daily results with a single snapshot per period."""
    day = date(2026, 1, 5)
    daily_engine, daily_ledger, _, _, run_daily = registered_day_factory(first_date=day)
    range_engine, range_ledger, _, _, run_range = registered_day_factory(first_date=day)
    small_engine, small_ledger, _, _, run_small_range = registered_day_factory(first_date=day)
    next_day = day + timedelta(days=1)
    run_daily()
    run_daily(business_date=next_day)

    snapshot_reads = Mock(wraps=runner.load_store_day_snapshot)
    monkeypatch.setattr(runner, "load_store_day_snapshot", snapshot_reads)
    timeline, sizes = _observe_buffering(monkeypatch)
    spec = RunSpec(day, next_day, seed=42)
    first, second = run_range(spec=spec)
    assert snapshot_reads.call_count == 1
    assert snapshot_reads.call_args.args[2] == day
    assert timeline.index(("simulated", next_day)) < timeline.index(("written", day))
    assert (first.business_date, second.business_date) == (day, next_day)
    assert (first.batch_sequence, second.batch_sequence) == (1, 2)
    assert _normalized_period_facts(range_engine, range_ledger.source_schema) == _normalized_period_facts(
        daily_engine, daily_ledger.source_schema
    )
    with range_engine.connect() as connection:
        schema = range_ledger.source_schema
        settled = connection.scalar(
            text(f"SELECT count(*) FROM {schema}.payments p JOIN {schema}.orders o ON o.id = p.order_id "
                 "WHERE o.order_date = :day AND p.payment_date = :next_day AND p.payment_status = 'paid'"),
            {"day": day, "next_day": next_day},
        )
        assert settled > 0
    assert run_range(spec=spec) == (first, second)
    assert snapshot_reads.call_count == 1

    small_budget = max(sizes.values())
    assert 0 < small_budget < sum(sizes.values())
    config, _ = generation_policy
    constrained = config.model_copy(update={"execution": ExecutionConfig(max_buffer_bytes=small_budget)})
    timeline.clear()
    snapshot_reads.reset_mock()
    run_small_range(spec=spec, generator_config=constrained)

    assert snapshot_reads.call_count == 1
    assert timeline.index(("simulated", day)) < timeline.index(("written", day))
    assert timeline.index(("written", day)) < timeline.index(("simulated", next_day))
    assert _normalized_period_facts(small_engine, small_ledger.source_schema) == _normalized_period_facts(
        range_engine, range_ledger.source_schema
    )


def test_monday_backfill_prices_orders_from_effective_catalog(registered_day_factory):
    """Reprice on Monday before writing baskets and keep earlier sale prices."""
    engine, ledger, dataset_id, sunday, run = registered_day_factory()
    monday = sunday + timedelta(days=1)
    schema = ledger.source_schema
    spec = RunSpec(sunday, monday, seed=42)

    first, second = run(spec=spec)
    with engine.connect() as connection:
        price_changes = connection.execute(text(f"""
            SELECT current.product_key, previous.price, current.price
            FROM {schema}.products current
            JOIN {schema}.products previous ON previous.id = current.product_key
            WHERE current.valid_from = :day AND previous.valid_to = :day
            ORDER BY current.product_key
        """), {"day": monday}).all()
        cost_changes = connection.execute(text(f"""
            SELECT current.product_id, previous.avg_cost, current.avg_cost
            FROM {schema}.costing current
            JOIN {schema}.costing previous USING (product_id, store_id)
            WHERE current.valid_from = :day AND previous.valid_to = :day
            ORDER BY current.product_id, current.store_id
        """), {"day": monday}).all()
        prices_wrong = connection.execute(text(f"""
            SELECT l.order_date
            FROM {schema}.order_product l
            JOIN {schema}.products p ON COALESCE(p.product_key, p.id) = l.product_id
              AND p.valid_from <= l.order_date AND (p.valid_to IS NULL OR p.valid_to > l.order_date)
            WHERE l.sales_price <> p.price
        """)).all()
        repriced_orders = connection.scalar(text(f"""
            SELECT count(*) FROM {schema}.order_product l
            JOIN {schema}.products p ON p.product_key = l.product_id
            WHERE l.order_date = :day AND p.valid_from = :day AND l.sales_price = p.price
        """), {"day": monday})
        wrong_totals = connection.scalar(text(f"""
            SELECT count(*) FROM (
                SELECT o.id FROM {schema}.orders o
                JOIN {schema}.order_product l ON l.order_id = o.id
                GROUP BY o.id, o.total_amount
                HAVING o.total_amount <> sum(round(l.quantity * l.sales_price, 2))
            ) mismatches
        """))
        assert not ledger.has_catalog_revision(connection, dataset_id, sunday)
        assert ledger.has_catalog_revision(connection, dataset_id, monday)

    assert price_changes and cost_changes and repriced_orders > 0
    assert {row[0] for row in price_changes} != {row[0] for row in cost_changes}
    assert all(0 < abs(after - before) <= before * Decimal("0.005")
               for _, before, after in (*price_changes, *cost_changes))
    assert prices_wrong == [] and wrong_totals == 0
    assert not first.inflation_evaluated and second.inflation_evaluated
    assert run(spec=spec) == (first, second)
    supplemental = run(business_date=monday, request_id="monday-extra")
    assert not supplemental.inflation_evaluated
    with engine.connect() as connection:
        assert connection.scalar(text(f"SELECT count(*) FROM {schema}.products WHERE valid_from = :day"),
                                 {"day": monday}) == len(price_changes)


def test_legacy_zero_change_marker_survives_upgrade(registered_day_factory, monkeypatch):
    """A zero-change evaluation stays complete when the old counts table is removed."""
    monday = date(2026, 1, 5)
    engine, ledger, _, _, run = registered_day_factory(first_date=monday, **SMALL_PERIOD_COUNTS)
    schema = ledger.source_schema
    evaluate = Mock(return_value={"products": 0, "costing": 0})
    monkeypatch.setattr(runner, "apply_inflation", evaluate)
    committed = run()
    assert committed.inflation_evaluated

    with engine.begin() as connection:
        connection.exec_driver_sql(f"ALTER TABLE {schema}.batches DROP COLUMN inflation_evaluated")
        connection.exec_driver_sql(f"""
            CREATE TABLE {schema}.batch_table_counts (
                batch_id uuid REFERENCES {schema}.batches(batch_id),
                source_table text,
                change_count bigint NOT NULL,
                PRIMARY KEY (batch_id, source_table)
            )
        """)
        connection.execute(
            text(f"INSERT INTO {schema}.batch_table_counts VALUES (:batch_id, 'products', 0)"),
            {"batch_id": committed.batch_id},
        )

    assert run(spec=RunSpec(monday, monday, seed=42)) == (committed,)
    supplemental = run(request_id="after-upgrade")
    assert not supplemental.inflation_evaluated
    evaluate.assert_called_once()
    with engine.connect() as connection:
        assert not inspect(connection).has_table("batch_table_counts", schema=schema)


def test_backfill_period_rolls_back_both_dates_when_second_write_fails(
    registered_day, generation_policy, monkeypatch, caplog
):
    """Roll back both dates after a late error and retry the period."""
    engine, ledger, _, day, run = registered_day
    next_day = day + timedelta(days=1)
    spec = RunSpec(day, next_day, seed=42)
    config, routing = generation_policy
    with engine.connect() as connection:
        snapshot = load_store_day_snapshot(connection, ledger.source_schema, day)
    refs = ReferenceAllocator()
    day_sizes = []
    for business_date in (day, next_day):
        size = 0
        for result in runner._simulate_snapshot_day(
            business_date, snapshot, config, routing, 42, lambda: "Generated Client", refs, **SIMULATION_OPTIONS
        ):
            size += sum(mutation.rows.estimated_size() for mutation in result.mutations)
            snapshot.states[result.next_state.store.id] = result.next_state
        day_sizes.append(size)
    assert all(size > 0 for size in day_sizes)
    constrained = config.model_copy(update={"execution": ExecutionConfig(max_buffer_bytes=max(day_sizes))})
    timeline, _ = _observe_buffering(monkeypatch)
    with monkeypatch.context() as patch:
        patch.setattr(ledger, "complete", _fail_completion_on(ledger, next_day))
        with (
            caplog.at_level("INFO", logger="ampere_generator.runner"),
            pytest.raises(DBAPIError, match="division by zero"),
        ):
            run(spec=spec, generator_config=constrained)
    assert timeline.index(("written", day)) < timeline.index(("simulated", next_day))
    assert len(caplog.messages) == 2
    assert all("status=prepared" in message for message in caplog.messages)

    with engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(ledger.batches)) == 0
        assert connection.scalar(text(f"SELECT count(*) FROM {ledger.source_schema}.orders")) == 0
        assert connection.scalar(text(f"SELECT count(*) FROM {ledger.source_schema}.clients")) == 100

    committed = run(spec=spec)
    assert [(batch.business_date, batch.batch_sequence) for batch in committed] == [(day, 1), (next_day, 2)]
    assert run(spec=spec) == committed


def _fail_completion_on(ledger, day):
    complete = ledger.complete

    def fail(connection, batch, *, inflation_evaluated):
        completed = complete(connection, batch, inflation_evaluated=inflation_evaluated)
        if batch.business_date == day:
            connection.exec_driver_sql("SELECT 1 / 0")
        return completed

    return fail


SMALL_PERIOD_COUNTS = {
    "client_count": 10,
    "courier_count": 12,
    "delivery_type_weights": {1: 1.0, 2: 0.0, 3: 0.0},
    "batch_size": 256,
}


@pytest.fixture
def small_period_policy(generation_policy):
    config, _ = generation_policy
    return config.model_copy(
        update={
            "basket": BasketConfig(
                avg_products=2, min_products=1, max_products=3, quantity_range=(1, 3), weight_range=(0.1, 1.0)
            )
        }
    )


def test_monthly_backfill_resumes_original_periods_after_february_rolls_back(
    registered_day_factory, small_period_policy, monkeypatch
):
    """Keep January committed when a 30-day request resumes in February."""
    january = date(2026, 1, 31)
    february = date(2026, 2, 1)
    march = date(2026, 3, 1)
    engine, ledger, dataset, _, run = registered_day_factory(first_date=january, **SMALL_PERIOD_COUNTS)
    schema = ledger.source_schema
    spec = RunSpec(january, march, seed=42)
    snapshot_reads = Mock(wraps=runner.load_store_day_snapshot)
    monkeypatch.setattr(runner, "load_store_day_snapshot", snapshot_reads)
    with monkeypatch.context() as patch:
        patch.setattr(ledger, "complete", _fail_completion_on(ledger, february))
        with pytest.raises(DBAPIError, match="division by zero"):
            run(spec=spec, generator_config=small_period_policy)

    assert [call.args[2] for call in snapshot_reads.call_args_list] == [january, february]
    with engine.connect() as connection:
        first = ledger.find(connection, dataset, january)
        assert first is not None and first.batch_sequence == 1
        assert connection.scalar(select(func.count()).select_from(ledger.batches)) == 1
        january_orders = connection.execute(text(f"SELECT * FROM {schema}.orders ORDER BY id")).all()
        assert january_orders and all(order.order_date == january for order in january_orders)
        pending = connection.execute(
            text(
                f"SELECT p.order_id, p.amount, p.method, p.payment_date FROM {schema}.payments p "
                f"JOIN {schema}.delivery_tracking t ON p.order_id = t.order_id "
                "WHERE t.status = 'delivered' AND p.payment_status = 'unpaid' ORDER BY p.order_id LIMIT 1"
            )
        ).one()
        assert pending.payment_date == february
    snapshot_reads.reset_mock()
    batches = run(spec=spec, generator_config=small_period_policy)
    assert [call.args[2] for call in snapshot_reads.call_args_list] == [february, march]
    assert batches[0] == first
    assert [batch.business_date for batch in batches] == [january + timedelta(days=offset) for offset in range(30)]
    assert [batch.batch_sequence for batch in batches] == list(range(1, 31))
    with engine.connect() as connection:
        assert (
            connection.execute(
                text(f"SELECT * FROM {schema}.orders WHERE order_date = :day ORDER BY id"), {"day": january}
            ).all()
            == january_orders
        )
        assert connection.execute(
            text(f"SELECT amount, method, payment_status, payment_date FROM {schema}.payments WHERE order_id = :id"),
            {"id": pending.order_id},
        ).one() == (pending.amount, pending.method, "paid", february)
        assert connection.scalar(select(func.count()).select_from(ledger.batches)) == 30


def test_runtime_policy_reuses_committed_batch_across_execution_tuning(registered_day_factory, tmp_path):
    """Replay committed work after changing execution limits."""
    engine, ledger, _, day, run = registered_day_factory(**SMALL_PERIOD_COUNTS)
    payload = {"orders": {"weekly_rate": 6.0, "min_orders": 4, "max_orders": 7}}
    path = tmp_path / "runtime.yaml"

    def load_policy():
        path.write_text(yaml.safe_dump(payload), encoding="utf-8")
        return load_runtime_policy(path)

    policy = load_policy()
    batch = run(runtime_policy=policy)
    assert batch.policy_fingerprint == policy.fingerprint()
    payload["execution"] = {"max_buffer_bytes": 1024, "sql_batch_size": 1}
    tuned = load_policy()
    assert run(runtime_policy=tuned) == batch
    assert run(spec=RunSpec(day, day, seed=42), runtime_policy=tuned) == (batch,)

    payload["operating"] = {"basket_chunk_size": 2}
    with pytest.raises(ValueError, match="does not match the requested seed, policy, or contract"):
        run(runtime_policy=load_policy())
    with engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(ledger.batches)) == 1


@pytest.mark.parametrize("range_mode", [False, True], ids=["daily", "range"])
def test_cli_initializes_ledger_after_bootstrap(
    postgres_source_factory, monkeypatch, tmp_path, capsys, caplog, range_mode
):
    """Start a fresh date or range and reuse committed batches on retry."""
    from ampere_bootstrap.main import main as bootstrap_main
    from ampere_generator.main import main as generator_main

    day = date(2026, 1, 1)
    engine, schema = postgres_source_factory(first_date=day, client_count=60, courier_count=25)
    ledger = BatchLedger(schema, schema)
    dataset_id = uuid4()
    url = engine.url
    postgres_target = {
        "postgres_host": url.host,
        "postgres_port": url.port,
        "postgres_database": url.database,
        "postgres_schema": ledger.source_schema,
    }
    bootstrap_path = tmp_path / "bootstrap.yaml"
    bootstrap_path.write_text(yaml.safe_dump({"target": postgres_target}), encoding="utf-8")
    generator_path = tmp_path / "generator.yaml"
    generator_path.write_text(
        yaml.safe_dump(
            {
                "target": {
                    **postgres_target,
                    "dataset_id": str(dataset_id),
                },
                "orders": {"weekly_rate": 6.0, "min_orders": 4, "max_orders": 7},
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("PGUSER", url.username)
    monkeypatch.setenv("PGPASSWORD", url.password)

    assert bootstrap_main(["--config", str(bootstrap_path)]) == 0
    assert f"{url.database}.{ledger.source_schema} source tables already exist" in capsys.readouterr().out
    base_args = ["--config", str(generator_path)]
    with pytest.raises(SystemExit) as error:
        generator_main([*base_args, "--run-date", day.isoformat(), "--generation-request-id", "extra"])
    assert error.value.code == 1
    assert "requires the latest completed business date" in capsys.readouterr().err
    with engine.connect() as connection:
        assert not inspect(connection).has_table("datasets", schema=schema)

    if not range_mode:
        with engine.begin() as connection:
            connection.exec_driver_sql(f"ALTER TABLE {schema}.products DROP COLUMN product_key")
    end = day + timedelta(days=6) if range_mode else day
    dates = (
        ["--start-date", day.isoformat(), "--end-date", end.isoformat()]
        if range_mode
        else ["--run-date", day.isoformat(), "--inflation", "TRUE"]
    )
    args = [*base_args, *dates]
    if range_mode:
        invalid_config = tmp_path / "small-buffer.yaml"
        payload = yaml.safe_load(generator_path.read_text(encoding="utf-8"))
        payload["execution"] = {"max_buffer_bytes": 1}
        invalid_config.write_text(yaml.safe_dump(payload), encoding="utf-8")
        with pytest.raises(SystemExit) as error:
            generator_main(["--config", str(invalid_config), *dates])
        assert error.value.code == 1
        assert "exceed max_buffer_bytes" in capsys.readouterr().err
        with engine.connect() as connection:
            assert not inspect(connection).has_table("datasets", schema=schema)
            assert connection.scalar(text(f"SELECT count(*) FROM {schema}.orders")) == 0

    generated = subprocess.run(
        [sys.executable, "-m", "ampere_generator", *args],
        capture_output=True,
        text=True,
        check=False,
    )
    assert generated.returncode == 0, generated.stderr
    with engine.connect() as connection:
        batch = ledger.find(connection, dataset_id, day)
        batches = ledger.completed_between(connection, dataset_id, day, end)
        assert ledger.find_dataset_start(connection, dataset_id) == day
        assert batches[0] == batch
        assert [item.business_date for item in batches] == [
            day + timedelta(days=offset) for offset in range((end - day).days + 1)
        ]
        if not range_mode:
            assert ledger.has_catalog_revision(connection, dataset_id, day)
            assert "product_key" in {column["name"] for column in inspect(connection).get_columns("products", schema=schema)}
    assert batch is not None and batch.status == "completed"
    lines = generated.stdout.splitlines()
    assert len(lines) == 2 * len(batches)
    progress_status = "prepared" if range_mode else "written"
    for line, record in zip(lines[:len(batches)], batches, strict=True):
        assert re.fullmatch(
            rf".+ \| INFO \| ampere_generator.runner \| "
            rf"business_date={record.business_date} status={progress_status} elapsed_seconds=\d+\.\d{{3}} "
            rf"buffered_mib=\d+\.\d rss_mib=\d+\.\d",
            line,
        )
        assert float(line.rsplit("rss_mib=", 1)[1]) > 0
    for line, record in zip(lines[len(batches):], batches, strict=True):
        assert re.fullmatch(
            rf".+ \| INFO \| ampere_generator.runner \| "
            rf"business_date={record.business_date} batch={record.batch_id} status=generated elapsed_seconds=\d+\.\d{{3}}",
            line,
        )

    env = {
        "PGHOST": url.host,
        "PGPORT": str(url.port),
        "PGDATABASE": url.database,
        "SCHEMA_INIT": ledger.source_schema,
        "AMPERE_DATASET_ID": str(dataset_id),
        "AMPERE_CONTRACT_VERSION": "100",
    }
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    with engine.connect() as connection:
        original_orders = connection.scalar(text(f"SELECT count(*) FROM {ledger.source_schema}.orders"))
    assert original_orders > 0

    with caplog.at_level("INFO", logger="ampere_generator.runner"):
        assert generator_main([*args, "--target-from-env"]) == 0
    assert caplog.messages == [
        f"business_date={record.business_date} batch={record.batch_id} status=reused" for record in batches
    ]
    with engine.connect() as connection:
        assert ledger.completed_between(connection, dataset_id, day, end) == batches
        assert connection.scalar(select(func.count()).select_from(ledger.batches)) == len(batches)
        assert connection.scalar(text(f"SELECT count(*) FROM {ledger.source_schema}.orders")) == original_orders

    if not range_mode:
        monkeypatch.setenv("AMPERE_DATASET_ID", str(uuid4()))
        with pytest.raises(SystemExit) as error:
            generator_main([*args, "--target-from-env"])
        assert error.value.code == 1
        assert "does not match the selected PostgreSQL source schema" in capsys.readouterr().err

        with engine.begin() as connection:
            ledger.metadata.drop_all(connection)
        with pytest.raises(SystemExit) as error:
            generator_main(args)
        assert error.value.code == 1
        assert "already contains orders" in capsys.readouterr().err
        with engine.connect() as connection:
            assert not inspect(connection).has_table("datasets", schema=schema)
            assert connection.scalar(text(f"SELECT count(*) FROM {schema}.orders")) == original_orders
    else:
        other_dataset_id = uuid4()
        with engine.begin() as connection:
            connection.execute(
                ledger.datasets.insert(),
                {"dataset_id": other_dataset_id, "source_schema": "other_source", "project_start_date": day},
            )

        changed_args = [*args, "--inflation", "TRUE"]
        with pytest.raises(SystemExit):
            generator_main(changed_args)
        assert "does not match the requested seed, policy, or contract" in capsys.readouterr().err

        monkeypatch.setenv("N_OF_INIT_CLIENTS", "60")
        monkeypatch.setenv("N_DELIVERY_RESOURCE", "25")
        monkeypatch.setattr("builtins.input", lambda _: "y")
        assert bootstrap_main(["--config", str(bootstrap_path), "--reset"]) == 0
        with engine.connect() as connection:
            assert connection.scalar(text(f"SELECT count(*) FROM {schema}.orders")) == 0
            assert connection.scalar(select(func.count()).select_from(ledger.batches)) == 0
            assert not inspect(connection).has_table("batch_table_counts", schema=schema)
            assert connection.scalars(select(ledger.datasets.c.dataset_id)).all() == [other_dataset_id]

        assert generator_main(changed_args) == 0
        with engine.connect() as connection:
            regenerated = ledger.completed_between(connection, dataset_id, day, end)
            assert len(regenerated) == len(batches)
            assert regenerated[0].batch_sequence == 1
            assert regenerated[0].batch_id != batch.batch_id
            assert connection.scalar(text(f"SELECT count(*) FROM {schema}.orders")) > 0
