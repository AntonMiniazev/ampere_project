from datetime import date, datetime
from decimal import Decimal

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from ampere_generator.config import (
    ClientsConfig,
    GeneratorConfig,
    OrderRoutingConfig,
    OrdersConfig,
    WeightedIds,
    load_config,
)
from ampere_generator.domain.changes import Operation
from ampere_generator.domain.models import ReferenceAllocator, Store, StoreState
from ampere_generator.domain.schemas import (
    ACTIVE_CLIENTS_SCHEMA,
    ASSORTMENT_SCHEMA,
    COURIER_CALENDAR_SCHEMA,
    COURIERS_SCHEMA,
    DEMAND_SCHEMA,
    ORDER_HEADERS_SCHEMA,
    ORDER_LINES_SCHEMA,
    PAYMENT_UPDATES_SCHEMA,
    PENDING_PAYMENTS_SCHEMA,
    PRICED_ORDERS_SCHEMA,
    empty_active_clients,
    empty_assortment,
    empty_courier_calendar,
    empty_couriers,
    empty_demand,
    empty_open_orders,
    empty_pending_payments,
)
from ampere_generator.simulation.orders import build_order_headers, generate_store_day_orders, simulate_store_day
from ampere_generator.simulation.demand import generate_demand
from ampere_generator.utils.random import make_store_day_streams

DAY = date(2026, 1, 2)
ORDER_DAY = date(2026, 1, 4)
NEXT_DAY = date(2026, 1, 5)
STATUS_IDS = {"created": 1, "packing": 2, "on delivery": 5, "delivered": 3}
STORE = Store(id=42, name="Test Store", city="Test City", zone_ids=(101, 103))
ROUTING = OrderRoutingConfig(
    sources=WeightedIds(ids=(1, 2), weights=(0.0, 1.0)),
    delivery_types=WeightedIds(ids=(2, 3), weights=(1.0, 0.0)),
)


def test_build_order_headers_preserves_demand_and_allocates_order_refs():
    """Keep arrival data, apply routing, and allocate distinct references."""
    demand = pl.DataFrame(
        [
            (101, STORE.id, DAY, datetime(2026, 1, 2, 8)),
            (-1, STORE.id, DAY, datetime(2026, 1, 2, 9)),
        ],
        schema=DEMAND_SCHEMA,
        orient="row",
    )
    refs = ReferenceAllocator()
    assert list(refs.allocate_client_refs(1)) == [-1]
    rng = make_store_day_streams(42, DAY, STORE.id).orders

    headers = build_order_headers(demand, STORE, ROUTING, rng, refs)

    assert headers.schema == ORDER_HEADERS_SCHEMA
    assert headers["order_ref"].to_list() == [-1, -2]
    assert_frame_equal(headers.select(demand.columns), demand)
    assert set(headers["order_zone_id"].to_list()) <= set(STORE.zone_ids)
    assert headers["order_source_id"].to_list() == [2, 2]
    assert headers["delivery_type_id"].to_list() == [2, 2]
    assert headers["courier_id"].null_count() == headers.height

    second = build_order_headers(demand, STORE, ROUTING, rng, refs)
    assert second["order_ref"].to_list() == [-3, -4]
    assert list(refs.allocate_client_refs(1)) == [-2]


def test_build_order_headers_returns_typed_empty_frame_without_using_refs():
    """An empty demand batch leaves the order counter at its starting value."""
    refs = ReferenceAllocator()
    rng = make_store_day_streams(42, DAY, STORE.id).orders

    headers = build_order_headers(empty_demand(), STORE, ROUTING, rng, refs)

    assert headers.is_empty()
    assert headers.schema == ORDER_HEADERS_SCHEMA
    assert list(refs.allocate_order_refs(1)) == [-1]


@pytest.fixture
def order_day_config() -> GeneratorConfig:
    """Use fixed population rates and enough weekly demand for a small store."""
    return GeneratorConfig(
        clients=ClientsConfig(churn_rates=(0.25, 0.25), acquisition_rates=(0.25, 0.25)),
        orders=OrdersConfig(weekly_rate=6.0, min_orders=4, max_orders=7),
        basket=load_config().basket,
    )


def _store_state(active_clients: pl.DataFrame, assortment: pl.DataFrame) -> StoreState:
    return StoreState(
        store=STORE,
        active_clients=active_clients,
        assortment=assortment,
        couriers=empty_couriers(),
        open_orders=empty_open_orders(),
        pending_payments=empty_pending_payments(),
        courier_calendar=empty_courier_calendar(),
    )


@pytest.fixture
def populated_store():
    """Start with eight active clients and two eligible products."""
    active_clients = pl.DataFrame(
        [(ref, STORE.id, ORDER_DAY) for ref in range(100, 108)],
        schema=ACTIVE_CLIENTS_SCHEMA,
        orient="row",
    )
    assortment = pl.DataFrame(
        [
            (STORE.id, 10, "units", Decimal("2.25"), 1.0, ORDER_DAY, None),
            (STORE.id, 11, "units", Decimal("5.50"), 1.0, ORDER_DAY, None),
        ],
        schema=ASSORTMENT_SCHEMA,
        orient="row",
    )
    return _store_state(active_clients, assortment)


def test_generate_store_day_orders_reconciles_population_and_basket_totals(order_day_config, populated_store):
    """Use today's eligible population and price every generated order."""
    starting_clients = populated_store.active_clients.clone()

    result = generate_store_day_orders(
        populated_store,
        ORDER_DAY,
        order_day_config,
        ROUTING,
        make_store_day_streams(42, ORDER_DAY, STORE.id),
        ReferenceAllocator(),
        lambda: "Test Client",
        arrival_start_hour=8,
        arrival_end_hour=12,
        basket_chunk_size=2,
    )

    assert len(result.clients.churned_client_refs) == result.clients.new_clients.height == 2
    assert not result.orders.is_empty()
    assert result.orders.schema == PRICED_ORDERS_SCHEMA
    assert result.order_lines.schema == ORDER_LINES_SCHEMA
    assert result.orders["arrival_at"].is_sorted()
    clients_with_orders = set(result.orders["client_ref"])
    assert clients_with_orders <= set(result.clients.active_clients["client_ref"])
    assert clients_with_orders.isdisjoint(result.clients.churned_client_refs)

    basket_totals = result.order_lines.group_by("order_ref").agg(
        pl.col("line_amount").sum().cast(PRICED_ORDERS_SCHEMA["total_amount"]).alias("total_amount")
    )
    assert_frame_equal(
        result.orders.select("order_ref", "total_amount").sort("order_ref"), basket_totals.sort("order_ref")
    )
    assert_frame_equal(populated_store.active_clients, starting_clients)


def test_generate_store_day_orders_leaves_empty_orders_and_refs_untouched(order_day_config):
    """Return typed empty results without consuming order references."""
    state = _store_state(empty_active_clients(), empty_assortment())
    refs = ReferenceAllocator()

    result = generate_store_day_orders(
        state,
        DAY,
        order_day_config,
        ROUTING,
        make_store_day_streams(42, DAY, STORE.id),
        refs,
        lambda: "Test Client",
        arrival_start_hour=8,
        arrival_end_hour=12,
        basket_chunk_size=2,
    )

    assert result.orders.is_empty()
    assert result.orders.schema == PRICED_ORDERS_SCHEMA
    assert_frame_equal(result.order_lines, pl.DataFrame(schema=ORDER_LINES_SCHEMA))
    assert list(refs.allocate_order_refs(1)) == [-1]


def test_simulate_store_day_emits_ordered_mutations_and_carries_pending_payments(order_day_config, populated_store):
    """Link dependent mutations and retain unpaid delivery evidence."""
    shift_start = datetime(2026, 1, 4, 8)
    shift_end = datetime(2026, 1, 4, 20)
    populated_store.couriers = pl.DataFrame([(7, STORE.id, 2, True)], schema=COURIERS_SCHEMA, orient="row")
    populated_store.courier_calendar = pl.DataFrame(
        [(7, shift_start, shift_start, shift_end)], schema=COURIER_CALENDAR_SCHEMA, orient="row"
    )
    starting_clients = populated_store.active_clients.clone()
    starting_calendar = populated_store.courier_calendar.clone()

    result = simulate_store_day(
        populated_store,
        ORDER_DAY,
        order_day_config,
        ROUTING,
        make_store_day_streams(42, ORDER_DAY, STORE.id),
        ReferenceAllocator(),
        lambda: "Test Client",
        arrival_start_hour=8,
        arrival_end_hour=12,
        basket_chunk_size=2,
        packing_seconds=600,
        service_seconds=1200,
        status_ids=STATUS_IDS,
        payment_method="card",
        settlement_delay_days=1,
    )

    assert result.business_date == ORDER_DAY
    assert [(mutation.table, mutation.operation) for mutation in result.mutations] == [
        ("clients", Operation.UPDATE),
        ("clients", Operation.INSERT),
        ("orders", Operation.INSERT),
        ("order_product", Operation.INSERT),
        ("order_status_history", Operation.INSERT),
        ("delivery_tracking", Operation.INSERT),
        ("delivery_tracking", Operation.UPDATE),
        ("order_status_history", Operation.INSERT),
        ("delivery_tracking", Operation.UPDATE),
        ("order_status_history", Operation.INSERT),
        ("payments", Operation.INSERT),
    ]
    (
        churn,
        acquisition,
        orders,
        lines,
        statuses,
        assignments,
        pickups,
        transit_statuses,
        deliveries,
        delivered_statuses,
        payments,
    ) = (mutation.rows for mutation in result.mutations)
    order_refs = set(orders["order_ref"])
    assert order_refs and all(ref < 0 for ref in order_refs)
    for dependent in (lines, assignments, statuses, pickups, deliveries, payments):
        assert set(dependent["order_ref"]) == order_refs
    assert pickups["status"].unique().to_list() == ["picked_up"]
    assert transit_statuses["order_status_id"].unique().to_list() == [STATUS_IDS["on delivery"]]
    assert_frame_equal(
        pickups.select("order_ref", pl.col("picked_up_at").alias("status_datetime")).sort("order_ref"),
        transit_statuses.select("order_ref", "status_datetime").sort("order_ref"),
    )
    assert deliveries["status"].unique().to_list() == ["delivered"]
    assert delivered_statuses["order_status_id"].unique().to_list() == [STATUS_IDS["delivered"]]
    assert_frame_equal(
        deliveries.select("order_ref", pl.col("delivered_at").alias("status_datetime")).sort("order_ref"),
        delivered_statuses.select("order_ref", "status_datetime").sort("order_ref"),
    )
    assert churn["updated_at"].to_list() == [ORDER_DAY, ORDER_DAY]
    assert churn["churned"].to_list() == [True, True]
    assert acquisition["churned"].to_list() == [False, False]
    eligible_refs = set(result.next_state.active_clients["client_ref"])
    assert eligible_refs == (set(starting_clients["client_ref"]) - set(churn["client_ref"])) | set(
        acquisition["client_ref"]
    )
    assert_frame_equal(result.next_state.open_orders, empty_open_orders())
    pending = result.next_state.pending_payments
    assert pending["payment_status"].unique().to_list() == ["unpaid"]
    assert pending["scheduled_date"].unique().to_list() == [NEXT_DAY]
    assert pending["delivered_on"].unique().to_list() == [ORDER_DAY]
    assert_frame_equal(
        pending.select("order_ref", "amount").sort("order_ref"),
        orders.select("order_ref", pl.col("total_amount").alias("amount")).sort("order_ref"),
    )
    assert result.next_state.courier_calendar["next_available_at"][0] == deliveries["delivered_at"].max()
    assert_frame_equal(populated_store.active_clients, starting_clients)
    assert_frame_equal(populated_store.courier_calendar, starting_calendar)


def test_simulate_store_day_settles_a_prior_payment_without_new_demand(order_day_config):
    """Settle a previously delivered order on a date with zero demand."""
    state = _store_state(empty_active_clients(), empty_assortment())
    state.pending_payments = pl.DataFrame(
        [(91, "card", Decimal("14.5000"), "unpaid", NEXT_DAY, ORDER_DAY)],
        schema=PENDING_PAYMENTS_SCHEMA,
        orient="row",
    )
    refs = ReferenceAllocator()

    result = simulate_store_day(
        state,
        NEXT_DAY,
        order_day_config,
        ROUTING,
        make_store_day_streams(42, NEXT_DAY, STORE.id),
        refs,
        lambda: "Test Client",
        arrival_start_hour=8,
        arrival_end_hour=12,
        basket_chunk_size=2,
        packing_seconds=600,
        service_seconds=1200,
        status_ids=STATUS_IDS,
        payment_method="card",
        settlement_delay_days=1,
    )

    (settlement,) = result.mutations
    assert (settlement.table, settlement.operation) == ("payments", Operation.UPDATE)
    assert_frame_equal(
        settlement.rows, pl.DataFrame([(91, "paid", NEXT_DAY)], schema=PAYMENT_UPDATES_SCHEMA, orient="row")
    )
    assert_frame_equal(result.next_state.pending_payments, empty_pending_payments())
    assert list(refs.allocate_order_refs(1)) == [-1]


def test_supplemental_day_settles_prior_payment_when_arrival_window_has_closed(order_day_config, populated_store):
    """Settle old payments when the arrival window has closed."""
    resume_at = datetime(2026, 1, 4, 12)
    populated_store.pending_payments = pl.DataFrame(
        [(91, "card", Decimal("14.5000"), "unpaid", ORDER_DAY, ORDER_DAY)],
        schema=PENDING_PAYMENTS_SCHEMA,
        orient="row",
    )
    rngs = make_store_day_streams(42, ORDER_DAY, STORE.id)
    assert_frame_equal(
        generate_demand(
            populated_store.active_clients,
            STORE,
            ORDER_DAY,
            order_day_config.orders,
            rngs.demand,
            arrival_start_hour=8,
            arrival_end_hour=12,
            resume_at=resume_at,
        ),
        empty_demand(),
    )

    result = simulate_store_day(
        populated_store,
        ORDER_DAY,
        order_day_config,
        ROUTING,
        rngs,
        ReferenceAllocator(),
        lambda: "Test Client",
        arrival_start_hour=8,
        arrival_end_hour=12,
        basket_chunk_size=2,
        packing_seconds=600,
        service_seconds=1200,
        status_ids=STATUS_IDS,
        payment_method="card",
        settlement_delay_days=1,
        resume_at=resume_at,
    )

    assert all(mutation.table != "orders" for mutation in result.mutations)
    (settlement,) = [mutation for mutation in result.mutations if mutation.table == "payments"]
    assert settlement.operation == Operation.UPDATE
    assert settlement.rows.rows() == [(91, "paid", ORDER_DAY)]
    assert_frame_equal(result.next_state.pending_payments, empty_pending_payments())
