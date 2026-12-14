"""Sample daily customers and generate their order arrival times."""

from datetime import date, datetime, time, timedelta

import numpy as np
import polars as pl

from ampere_generator.config import OrdersConfig
from ampere_generator.domain.models import Store
from ampere_generator.domain.schemas import DEMAND_SCHEMA, empty_demand


def sample_order_count(active_count: int, config: OrdersConfig, rng: np.random.Generator) -> int:
    """Estimate daily order count from the eligible client population.

    Draw a beta-distributed weekly rate using the configured range, mean, and
    shape, then convert it to a daily count. Cap the result at the active
    population so later sampling can choose distinct clients.

    Args:
        active_count: Number of clients eligible to place an order.
        config: Weekly order-rate bounds and distribution shape.
        rng: Random generator advanced by sampling.

    Returns:
        Daily order count capped by the eligible population.
    """
    if active_count <= 0:
        return 0

    low, high = config.min_orders, config.max_orders
    mean_fraction = (config.weekly_rate - low) / (high - low)
    alpha = config.beta_alpha
    beta = alpha * (1.0 - mean_fraction) / mean_fraction
    weekly_rate = low + rng.beta(alpha, beta) * (high - low)
    return min(int(active_count * weekly_rate / 7), active_count)


def generate_demand(
    eligible_clients: pl.DataFrame,
    store: Store,
    day: date,
    config: OrdersConfig,
    rng: np.random.Generator,
    *,
    arrival_start_hour: int,
    arrival_end_hour: int,
    resume_at: datetime | None = None,
) -> pl.DataFrame:
    """Build one demand row per sampled client for a store and date.

    Validate the arrival-hour window, obtain the row count from
    sample_order_count, and choose that many client references without
    replacement. Generate sorted arrival timestamps within the window and return
    a typed demand frame, which may be empty.

    Args:
        eligible_clients: Active clients available for order sampling.
        store: Store receiving the demand.
        day: Business date used for arrival timestamps.
        config: Order demand policy.
        rng: Random generator advanced by demand and arrival sampling.
        arrival_start_hour: First hour for arrivals, inclusive.
        arrival_end_hour: Hour at which arrivals stop, exclusive.
        resume_at: Optional earliest time for a supplemental request.

    Returns:
        Typed demand rows in arrival order, with at most one row per client.
    """
    if not 0 <= arrival_start_hour < arrival_end_hour <= 24:
        raise ValueError("Arrival hours must satisfy 0 <= start < end <= 24")

    start_second = arrival_start_hour * 3600
    end_second = arrival_end_hour * 3600
    if resume_at is not None:
        elapsed = resume_at - datetime.combine(day, time.min)
        whole_seconds, remainder = divmod(elapsed, timedelta(seconds=1))
        start_second = max(start_second, whole_seconds + bool(remainder))
    if start_second >= end_second:
        return empty_demand()

    count = sample_order_count(eligible_clients.height, config, rng)
    if count == 0:
        return empty_demand()

    client_refs = rng.choice(eligible_clients["client_ref"].to_numpy(), size=count, replace=False)
    offsets = np.sort(rng.integers(start_second, end_second, size=count))
    midnight = np.datetime64(day.isoformat(), "us")
    arrivals = midnight + offsets.astype("timedelta64[s]")

    return pl.DataFrame(
        {
            "client_ref": client_refs,
            "store_id": [store.id] * count,
            "order_date": [day] * count,
            "arrival_at": arrivals,
        },
        schema=DEMAND_SCHEMA,
    )
