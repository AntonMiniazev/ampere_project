from decimal import Decimal

import numpy as np
import polars as pl
import pytest
from polars.testing import assert_frame_equal

from ampere_generator.config import BasketConfig
from ampere_generator.domain.schemas import (
    BASKET_SELECTION_SCHEMA,
    ORDER_LINES_SCHEMA,
    ORDER_TOTALS_SCHEMA,
    empty_basket_selections,
)
from ampere_generator.simulation.basket import _price_order_lines, build_order_lines


@pytest.fixture
def selections() -> pl.DataFrame:
    """Provide two baskets with both whole-item and weighted products."""
    return pl.DataFrame(
        [
            (-1, 10, "units", Decimal("2.25")),
            (-1, 20, "kg", Decimal("3.10")),
            (-1, 30, "kg", Decimal("1.01")),
            (-2, 10, "units", Decimal("5.50")),
        ],
        schema=BASKET_SELECTION_SCHEMA,
        orient="row",
    )


def test_order_totals_sum_individually_rounded_lines(selections):
    """Round each half-cent line before summing the order total."""
    quantities = np.array([200, 125, 50, 100], dtype=np.int64)

    lines, totals = _price_order_lines(selections, quantities)

    expected_lines = pl.DataFrame(
        [
            (-1, 10, Decimal("2.00"), Decimal("2.25"), Decimal("4.50")),
            (-1, 20, Decimal("1.25"), Decimal("3.10"), Decimal("3.88")),
            (-1, 30, Decimal("0.50"), Decimal("1.01"), Decimal("0.51")),
            (-2, 10, Decimal("1.00"), Decimal("5.50"), Decimal("5.50")),
        ],
        schema=ORDER_LINES_SCHEMA,
        orient="row",
    )
    expected_totals = pl.DataFrame(
        [(-1, Decimal("8.8900")), (-2, Decimal("5.5000"))],
        schema=ORDER_TOTALS_SCHEMA,
        orient="row",
    )
    assert_frame_equal(lines, expected_lines)
    assert_frame_equal(totals, expected_totals)


def test_build_order_lines_samples_supported_quantities_and_handles_empty_input(selections):
    """Use unit-specific bounds and retain both schemas when empty."""
    config = BasketConfig(
        avg_products=3,
        min_products=2,
        max_products=4,
        quantity_range=(1, 3),
        weight_range=(0.501, 1.259),
    )
    rng = np.random.default_rng(42)

    lines, totals = build_order_lines(selections, config, rng)
    rng_state = rng.bit_generator.state
    empty_lines, empty_totals = build_order_lines(empty_basket_selections(), config, rng)

    assert_frame_equal(lines.select("order_ref", "product_id"), selections.select("order_ref", "product_id"))
    assert lines.schema == ORDER_LINES_SCHEMA
    assert totals.schema == ORDER_TOTALS_SCHEMA
    quantities = lines["quantity"].to_list()
    for quantity in (quantities[0], quantities[3]):
        assert quantity in {Decimal("1.00"), Decimal("2.00")}
    for quantity in quantities[1:3]:
        assert Decimal("0.51") <= quantity <= Decimal("1.25")
    assert empty_lines.is_empty() and empty_lines.schema == ORDER_LINES_SCHEMA
    assert empty_totals.is_empty() and empty_totals.schema == ORDER_TOTALS_SCHEMA
    assert rng.bit_generator.state == rng_state
