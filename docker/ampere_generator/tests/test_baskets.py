from datetime import date, datetime
from decimal import Decimal

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from ampere_generator.config import BasketConfig
from ampere_generator.domain.schemas import (
    ASSORTMENT_SCHEMA,
    BASKET_SELECTION_SCHEMA,
    ORDER_HEADERS_SCHEMA,
    empty_assortment,
    empty_order_headers,
)
from ampere_generator.simulation.basket import build_basket_selections
from ampere_generator.utils.random import make_store_day_streams


@pytest.fixture
def basket_inputs():
    """Provide two orders and two products with positive weights."""
    day = date(2026, 1, 2)
    arrival = datetime(2026, 1, 2, 10)
    headers = pl.DataFrame(
        [
            (-1, 101, 42, 5, day, arrival, 1, 1, None),
            (-2, 102, 42, 5, day, arrival, 1, 1, None),
        ],
        schema=ORDER_HEADERS_SCHEMA,
        orient="row",
    )
    started = date(2026, 1, 1)
    assortment = pl.DataFrame(
        [
            (42, 30, "kg", Decimal("5.50"), 3.0, day, None),
            (42, 20, "units", Decimal("3.00"), 0.0, started, None),
            (42, 10, "units", Decimal("2.25"), 1.0, started, None),
            (42, 40, "units", Decimal("4.00"), 1.0, started, day),
            (42, 50, "units", Decimal("5.00"), 1.0, date(2026, 1, 3), None),
            (99, 60, "units", Decimal("6.00"), 1.0, started, None),
        ],
        schema=ASSORTMENT_SCHEMA,
        orient="row",
    )
    config = BasketConfig(
        avg_products=4,
        min_products=3,
        max_products=5,
        quantity_range=(1, 2),
        weight_range=(0.5, 1.0),
    )
    rng = make_store_day_streams(42, day, 42).baskets
    return headers, assortment, config, rng


def test_baskets_keep_eligible_products_and_order_identity_across_chunks(basket_inputs):
    """Select each usable product once per order with its catalog details."""
    headers, assortment, config, rng = basket_inputs

    actual = build_basket_selections(headers, assortment, config, rng, chunk_size=1)

    expected = pl.DataFrame(
        [
            (-1, 10, "units", Decimal("2.25")),
            (-1, 30, "kg", Decimal("5.50")),
            (-2, 10, "units", Decimal("2.25")),
            (-2, 30, "kg", Decimal("5.50")),
        ],
        schema=BASKET_SELECTION_SCHEMA,
        orient="row",
    )
    assert_frame_equal(actual, expected)


def test_baskets_handle_all_zero_weights_and_empty_demand(basket_inputs):
    """Use equal weights for a zero-weight catalog and type empty demand."""
    headers, assortment, config, rng = basket_inputs
    zero_weight_assortment = assortment.filter(pl.col("product_id").is_in([10, 30])).with_columns(
        selection_weight=pl.lit(0.0)
    )

    actual = build_basket_selections(headers.head(1), zero_weight_assortment, config, rng, chunk_size=1)
    empty = build_basket_selections(empty_order_headers(), empty_assortment(), config, rng, chunk_size=1)

    expected = pl.DataFrame(
        [(-1, 10, "units", Decimal("2.25")), (-1, 30, "kg", Decimal("5.50"))],
        schema=BASKET_SELECTION_SCHEMA,
        orient="row",
    )
    assert_frame_equal(actual, expected)
    assert empty.is_empty()
    assert empty.schema == BASKET_SELECTION_SCHEMA
