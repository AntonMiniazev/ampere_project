"""Sample products and price line items for store orders."""

from datetime import date
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal

import numpy as np
import polars as pl

from ampere_generator.config import BasketConfig
from ampere_generator.domain.schemas import (
    BASKET_SELECTION_SCHEMA,
    ORDER_LINES_SCHEMA,
    ORDER_TOTALS_SCHEMA,
    empty_basket_selections,
    empty_order_lines,
    empty_order_totals,
)


def build_basket_selections(
    order_headers: pl.DataFrame,
    assortment: pl.DataFrame,
    config: BasketConfig,
    rng: np.random.Generator,
    *,
    chunk_size: int,
) -> pl.DataFrame:
    """Select a unique set of products for each order in a store day.

    _prepare_catalog supplies the eligible products and their weights, and beta
    draws determine basket sizes capped at the catalog size. Each chunk ranks
    random product keys to sample without replacement and returns a typed frame
    ordered by input order and product ID.

    Args:
        order_headers: New orders with their order references and store date.
        assortment: Candidate products, weights, and prices for the store.
        config: Basket size and quantity policy.
        rng: Random generator advanced by sampling.
        chunk_size: Maximum number of orders sampled together.

    Returns:
        Typed frame with one row per selected order and product pair.

    Raises:
        ValueError: The store has no usable assortment or its catalog weights
            are invalid.
    """
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    if order_headers.is_empty():
        return empty_basket_selections()

    store_id = order_headers["store_id"][0]
    day = order_headers["order_date"][0]
    catalog, weights = _prepare_catalog(assortment, store_id, day)

    low, high = config.min_products, config.max_products
    mean_fraction = (config.avg_products - low) / (high - low)
    alpha = config.beta_alpha
    beta = alpha * (1.0 - mean_fraction) / mean_fraction
    draws = rng.beta(alpha, beta, size=order_headers.height)
    requested = (low + draws * (high - low)).astype(np.int64)
    basket_sizes = np.minimum(requested, catalog.height)

    order_parts = []
    product_parts = []
    for start in range(0, order_headers.height, chunk_size):
        chunk_sizes = basket_sizes[start : start + chunk_size]
        # Larger weights tend to give smaller keys within each order.
        keys = rng.exponential(size=(len(chunk_sizes), catalog.height)) / weights
        for size in np.unique(chunk_sizes):
            k = int(size)
            local_rows = np.flatnonzero(chunk_sizes == k)
            selected = np.argpartition(keys[local_rows], kth=k - 1, axis=1)[:, :k]
            order_parts.append(np.repeat(start + local_rows, k))
            product_parts.append(selected.reshape(-1))

    order_positions = np.concatenate(order_parts)
    product_positions = np.concatenate(product_parts)
    # Sort by input order and then by catalog position, which follows product ID.
    line_order = np.lexsort((product_positions, order_positions))
    order_positions = order_positions[line_order]
    product_positions = product_positions[line_order]
    return pl.DataFrame(
        {
            "order_ref": order_headers["order_ref"].gather(order_positions),
            "product_id": catalog["product_id"].gather(product_positions),
            "unit_type": catalog["unit_type"].gather(product_positions),
            "sales_price": catalog["price"].gather(product_positions),
        },
        schema=BASKET_SELECTION_SCHEMA,
    )


def _prepare_catalog(assortment: pl.DataFrame, store_id: int, day: date) -> tuple[pl.DataFrame, np.ndarray]:
    """Find products that are valid for the store on the requested date.

    The validity window includes valid_from and excludes valid_to, and a null
    end date leaves the product available indefinitely. Reject missing catalogs,
    duplicate product IDs, and invalid weights, then return products in ID order
    with positive weights or uniform weights when all are zero.

    Args:
        assortment: Candidate products and validity windows.
        store_id: Store whose catalog is needed.
        day: Business date for product availability.

    Returns:
        A tuple containing eligible products and aligned sampling weights.
    """
    catalog = assortment.filter(
        (pl.col("store_id") == store_id)
        & (pl.col("valid_from") <= day)
        & (pl.col("valid_to").is_null() | (pl.col("valid_to") > day))
    ).sort("product_id")

    if catalog.is_empty():
        raise ValueError(f"No valid products found for store_id {store_id} on {day}")
    if catalog["product_id"].n_unique() != catalog.height:
        raise ValueError(f"Duplicate product IDs found in catalog for store_id {store_id} on {day}")

    weights = catalog["selection_weight"].to_numpy()
    if not np.isfinite(weights).all() or (weights < 0).any():
        raise ValueError(f"Invalid selection weights for store_id {store_id} on {day}")

    if not (weights > 0).any():
        return catalog, np.ones(catalog.height)

    catalog = catalog.filter(pl.col("selection_weight") > 0)
    return catalog, catalog["selection_weight"].to_numpy()


def build_order_lines(
    selections: pl.DataFrame,
    config: BasketConfig,
    rng: np.random.Generator,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Turn selected products into priced lines and per-order totals.

    _sample_quantity_hundredths draws quantities in integer hundredths, and
    _price_order_lines applies exact cent rounding and aggregates the amounts.
    An empty selection returns typed empty line and total frames.

    Args:
        selections: Product selections with sale prices and unit types.
        config: Quantity and weight sampling policy.
        rng: Random generator advanced by quantity sampling.

    Returns:
        A tuple containing priced order lines and totals by order reference.
    """
    if selections.is_empty():
        return empty_order_lines(), empty_order_totals()

    quantity_hundredths = _sample_quantity_hundredths(selections, config, rng)
    return _price_order_lines(selections, quantity_hundredths)


def _sample_quantity_hundredths(selections: pl.DataFrame, config: BasketConfig, rng: np.random.Generator) -> np.ndarray:
    """Draw one quantity per selected product in integer hundredths.

    Rows marked units receive whole-item counts, while other rows receive values
    on a hundredth-unit grid. Validate the relevant numeric bounds before
    consuming either set of random draws, then return quantities in selection
    order.

    Args:
        selections: Selected products with their unit types.
        config: Quantity and weight bounds.
        rng: Random generator advanced by sampling.

    Returns:
        Integer quantities in hundredths, aligned with the selection rows.
    """
    unit_types = selections["unit_type"]
    if unit_types.null_count():
        raise ValueError("Unit type is required for quantity sampling")

    unit_mask = unit_types.to_numpy() == "units"
    unit_count = int(unit_mask.sum())
    weight_count = selections.height - unit_count
    quantities = np.empty(selections.height, dtype=np.int64)

    low, high = config.quantity_range
    if unit_count and high - 1 > 9999:
        raise ValueError("Whole-item quantity exceeds numeric(6,2) precision")

    weight_bounds = None
    if weight_count:
        weight_low, weight_high = config.weight_range
        first = int((Decimal(str(weight_low)) * 100).to_integral_value(rounding=ROUND_CEILING))
        last = int((Decimal(str(weight_high)) * 100).to_integral_value(rounding=ROUND_FLOOR))
        if not 1 <= first <= last <= 999_999:
            raise ValueError("Weight range must contain positive hundredths within numeric(6,2) precision")
        weight_bounds = (first, last + 1)

    # Check both applicable ranges before consuming any random draws.
    if unit_count:
        quantities[unit_mask] = rng.integers(low, high, size=unit_count) * 100
    if weight_bounds is not None:
        quantities[~unit_mask] = rng.integers(*weight_bounds, size=weight_count)
    return quantities


def _price_order_lines(selections: pl.DataFrame, quantity_hundredths: np.ndarray) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Calculate each line amount from its quantity and sales price.

    Multiply integer price cents by quantity hundredths and round the result to
    cents before converting to the declared decimal types. Group those rounded
    amounts by order_ref to build a total that reconciles exactly with the
    returned lines.

    Args:
        selections: Selected products with sale prices.
        quantity_hundredths: Sampled quantities aligned with the selected rows.

    Returns:
        A tuple containing priced lines and totals by order reference.
    """
    prices = selections["sales_price"]
    if prices.null_count() or (prices < 0).any():
        raise ValueError("Sales prices must be present and nonnegative")

    price_cents = selections.select((pl.col("sales_price") * Decimal("100")).cast(pl.Int64)).to_series()
    # The product is in hundredths of a cent. Add half a cent before truncating.
    line_cents = (quantity_hundredths * price_cents.to_numpy() + 50) // 100
    amounts = selections.with_columns(
        pl.Series("quantity_hundredths", quantity_hundredths),
        pl.Series("line_cents", line_cents),
    )
    hundredth = Decimal("0.01")
    lines = amounts.select(
        "order_ref",
        "product_id",
        (pl.col("quantity_hundredths").cast(pl.Decimal(38, 0)) * hundredth)
        .cast(ORDER_LINES_SCHEMA["quantity"])
        .alias("quantity"),
        "sales_price",
        (pl.col("line_cents").cast(pl.Decimal(38, 0)) * hundredth)
        .cast(ORDER_LINES_SCHEMA["line_amount"])
        .alias("line_amount"),
    )
    totals = amounts.group_by("order_ref", maintain_order=True).agg(
        (pl.col("line_cents").cast(pl.Decimal(38, 0)).sum() * hundredth)
        .cast(ORDER_TOTALS_SCHEMA["total_amount"])
        .alias("total_amount")
    )
    return lines, totals
