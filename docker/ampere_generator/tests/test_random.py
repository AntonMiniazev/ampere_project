from datetime import date

import numpy as np
from numpy.testing import assert_array_equal

from ampere_generator.utils.random import make_rng, make_store_day_streams


def test_make_rng_reproduces_sequence_for_same_keys():
    """Fresh generators seeded with the same keys start at the same point."""
    keys = ("2026-01-01", "store:42", "demand")
    first_rng = make_rng(42, *keys)
    second_rng = make_rng(42, *keys)

    first_draw = first_rng.integers(0, 1_000_000, size=8)
    second_draw = second_rng.integers(0, 1_000_000, size=8)

    assert_array_equal(first_draw, second_draw)


def test_make_rng_keeps_phase_streams_independent():
    """Drawing from baskets leaves the demand sequence at its starting point."""
    store_day = ("2026-01-01", "store:42")
    demand_rng = make_rng(42, *store_day, "demand")
    basket_rng = make_rng(42, *store_day, "baskets")
    expected_rng = make_rng(42, *store_day, "demand")
    expected_demand = expected_rng.integers(0, 1_000_000, size=8)

    basket_draw = basket_rng.integers(0, 1_000_000, size=8)
    demand_draw = demand_rng.integers(0, 1_000_000, size=8)

    assert not np.array_equal(basket_draw, expected_demand)
    assert_array_equal(demand_draw, expected_demand)


def test_make_store_day_streams_intended_keys():
    """Each stream starts with the sequence for its intended phase key."""
    streams = make_store_day_streams(42, date(2026, 1, 1), 42)

    streams_and_keys = [
        (streams.clients, "clients"),
        (streams.demand, "demand"),
        (streams.orders, "orders"),
        (streams.baskets, "baskets"),
        (streams.fulfillment, "open-fulfillment"),
        (streams.fulfillment_current, "current-fulfillment"),
        (streams.payments, "payments"),
    ]

    for actual_rng, phase_key in streams_and_keys:
        expected_rng = make_rng(42, "2026-01-01", "store:42", phase_key)

        actual = actual_rng.integers(0, 1_000_000, size=8)
        expected = expected_rng.integers(0, 1_000_000, size=8)

        assert_array_equal(actual, expected, err_msg=f"Phase: {phase_key}")


def test_make_store_day_streams_vary_by_date_and_store():
    """Change the demand stream when either date or store changes."""
    day = date(2026, 1, 1)
    original = make_store_day_streams(42, day, 42)
    different_day = make_store_day_streams(42, date(2026, 1, 2), 42)
    different_store = make_store_day_streams(42, day, 43)

    original_draw = original.demand.integers(0, 1_000_000, size=8)
    different_day_draw = different_day.demand.integers(0, 1_000_000, size=8)
    different_store_draw = different_store.demand.integers(0, 1_000_000, size=8)

    assert not np.array_equal(original_draw, different_day_draw)
    assert not np.array_equal(original_draw, different_store_draw)
