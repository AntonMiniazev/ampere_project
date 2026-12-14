from datetime import date

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from ampere_generator.config import ClientsConfig
from ampere_generator.domain.models import ReferenceAllocator, Store, StoreState
from ampere_generator.domain.schemas import (
    ACTIVE_CLIENTS_SCHEMA,
    NEW_CLIENTS_SCHEMA,
    empty_active_clients,
    empty_assortment,
    empty_courier_calendar,
    empty_couriers,
    empty_open_orders,
    empty_pending_payments,
)
from ampere_generator.simulation.clients import apply_client_churn, sample_churned_client_refs, simulate_client_day
from ampere_generator.utils.random import make_store_day_streams


@pytest.fixture
def active_clients():
    """Provide five active clients belonging to the same store."""
    day = date(2026, 1, 1)
    return pl.DataFrame(
        [(client_ref, 42, day) for client_ref in range(101, 106)],
        schema=ACTIVE_CLIENTS_SCHEMA,
        orient="row",
    )


def test_sample_churned_client_refs_selects_two_distinct_clients(active_clients):
    """Select two distinct references from five clients at a half rate."""
    config = ClientsConfig(churn_rates=(0.5, 0.5), acquisition_rates=(0, 0))
    # This seed would repeat a reference if sampling used replacement.
    rng = make_store_day_streams(45, date(2026, 1, 1), 42).clients

    result = sample_churned_client_refs(active_clients, config, rng)

    selected_refs = set(result.to_list())
    assert len(result) == 2
    assert len(selected_refs) == 2
    assert selected_refs <= set(active_clients["client_ref"].to_list())


def test_sample_churned_client_refs_returns_typed_empty_series_at_zero_rate(active_clients):
    """Return a typed empty series when the churn rate is zero."""
    config = ClientsConfig(churn_rates=(0, 0), acquisition_rates=(0, 0))
    rng = make_store_day_streams(45, date(2026, 1, 1), 42).clients

    result = sample_churned_client_refs(active_clients, config, rng)

    assert result.is_empty()
    assert result.name == "client_ref"
    assert result.dtype == pl.Int64


def test_apply_client_churn_keeps_unselected_rows_in_order(active_clients):
    """Remove selected clients without mutating the input frame."""
    original = active_clients.clone()
    selected = pl.Series("client_ref", [104, 102], dtype=pl.Int64)
    day = date(2026, 1, 1)
    expected = pl.DataFrame(
        [(ref, 42, day) for ref in (101, 103, 105)],
        schema=ACTIVE_CLIENTS_SCHEMA,
        orient="row",
    )

    result = apply_client_churn(active_clients, selected)

    assert_frame_equal(result, expected)
    assert_frame_equal(active_clients, original)


def test_apply_client_churn_preserves_schema_when_all_clients_leave(active_clients):
    """Keep the active client schema even when every client churns."""
    result = apply_client_churn(active_clients, active_clients["client_ref"])

    assert result.is_empty()
    assert result.schema == ACTIVE_CLIENTS_SCHEMA


def make_client_store_state(store_id, active_clients):
    """Build a store state with typed empty frames for the unused inputs."""
    return StoreState(
        store=Store(id=store_id, name="Test Store", city="Test City", zone_ids=(1,)),
        active_clients=active_clients,
        assortment=empty_assortment(),
        couriers=empty_couriers(),
        open_orders=empty_open_orders(),
        pending_payments=empty_pending_payments(),
        courier_calendar=empty_courier_calendar(),
    )


def test_simulate_client_day_applies_churn_and_acquisition_with_shared_refs(active_clients):
    """Use the starting count for both changes and share the allocator."""
    day = date(2026, 1, 2)
    policy = ClientsConfig(churn_rates=(0.5, 0.5), acquisition_rates=(0.5, 0.5))
    allocator = ReferenceAllocator()
    state = make_client_store_state(42, active_clients)
    original = active_clients.clone()

    result = simulate_client_day(
        state, day, policy, make_store_day_streams(42, day, 42).clients, allocator, lambda: "Test Client"
    )

    original_refs = original["client_ref"].to_list()
    churned_refs = set(result.churned_client_refs.to_list())
    assert len(result.churned_client_refs) == len(churned_refs) == 2
    assert churned_refs <= set(original_refs)
    assert result.new_clients.schema == NEW_CLIENTS_SCHEMA
    assert result.new_clients.rows() == [(-1, "Test Client", 42, day), (-2, "Test Client", 42, day)]
    assert result.active_clients.schema == ACTIVE_CLIENTS_SCHEMA
    survivors = [ref for ref in original_refs if ref not in churned_refs]
    assert result.active_clients["client_ref"].to_list() == survivors + [-1, -2]
    assert_frame_equal(state.active_clients, original)

    other_clients = active_clients.with_columns(
        pl.col("client_ref") + 100,
        pl.lit(7, dtype=pl.Int64).alias("preferred_store_id"),
    )
    other_result = simulate_client_day(
        make_client_store_state(7, other_clients),
        day,
        policy,
        make_store_day_streams(42, day, 7).clients,
        allocator,
        lambda: "Test Client",
    )
    assert other_result.new_clients["client_ref"].to_list() == [-3, -4]


def test_simulate_client_day_returns_typed_empty_changes_for_empty_store():
    """An empty store has no churn or acquisition at positive rates."""
    day = date(2026, 1, 2)
    policy = ClientsConfig(churn_rates=(0.5, 0.5), acquisition_rates=(0.5, 0.5))
    allocator = ReferenceAllocator()

    def unexpected_name():
        pytest.fail("Empty stores should not generate names")

    result = simulate_client_day(
        make_client_store_state(42, empty_active_clients()),
        day,
        policy,
        make_store_day_streams(42, day, 42).clients,
        allocator,
        unexpected_name,
    )

    assert result.churned_client_refs.is_empty()
    assert result.churned_client_refs.name == "client_ref"
    assert result.churned_client_refs.dtype == pl.Int64
    assert result.new_clients.is_empty()
    assert result.new_clients.schema == NEW_CLIENTS_SCHEMA
    assert result.active_clients.is_empty()
    assert result.active_clients.schema == ACTIVE_CLIENTS_SCHEMA
    assert list(allocator.allocate_client_refs(1)) == [-1]
