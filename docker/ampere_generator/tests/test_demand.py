from datetime import date, datetime

import polars as pl

from ampere_generator.config import OrdersConfig
from ampere_generator.domain.models import Store
from ampere_generator.domain.schemas import ACTIVE_CLIENTS_SCHEMA, DEMAND_SCHEMA, empty_active_clients
from ampere_generator.simulation.demand import generate_demand
from ampere_generator.utils.random import make_store_day_streams

DAY = date(2026, 1, 2)
STORE = Store(id=42, name="Test Store", city="Test City", zone_ids=(1,))


def demand_for_test_store(eligible_clients, config):
    """Run one store day with a fresh stream and a fixed arrival window."""
    rng = make_store_day_streams(42, DAY, STORE.id).demand
    return generate_demand(
        eligible_clients,
        STORE,
        DAY,
        config,
        rng,
        arrival_start_hour=8,
        arrival_end_hour=10,
    )


def test_generate_demand_scales_daily_count_and_caps_orders_at_population():
    """Sample distinct clients and keep arrivals in the store's window."""
    client_refs = [-1, 101, 102, 103, 104, 105, 106]
    eligible_clients = pl.DataFrame(
        [(ref, STORE.id, DAY) for ref in client_refs],
        schema=ACTIVE_CLIENTS_SCHEMA,
        orient="row",
    )

    result = demand_for_test_store(eligible_clients, OrdersConfig(weekly_rate=2.5, min_orders=2, max_orders=3))

    assert result.height == 2
    assert result.schema == DEMAND_SCHEMA
    selected = set(result["client_ref"].to_list())
    assert len(selected) == 2
    assert selected <= set(client_refs)
    assert result["store_id"].to_list() == [STORE.id, STORE.id]
    assert result["order_date"].to_list() == [DAY, DAY]
    arrivals = result["arrival_at"]
    assert arrivals.is_sorted()
    assert datetime(2026, 1, 2, 8) <= arrivals[0] <= arrivals[-1] < datetime(2026, 1, 2, 10)

    capped = demand_for_test_store(eligible_clients, OrdersConfig(weekly_rate=16, min_orders=14, max_orders=18))

    assert capped.height == len(client_refs)
    assert set(capped["client_ref"].to_list()) == set(client_refs)


def test_generate_demand_returns_typed_empty_frame_for_empty_store():
    """An empty eligible population produces no order arrivals."""
    result = demand_for_test_store(empty_active_clients(), OrdersConfig(weekly_rate=2.5, min_orders=2, max_orders=3))

    assert result.is_empty()
    assert result.schema == DEMAND_SCHEMA
