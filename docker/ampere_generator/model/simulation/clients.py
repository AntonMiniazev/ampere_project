"""Model customer churn, acquisition, and eligibility for demand."""

from collections.abc import Callable
from datetime import date

import numpy as np
import polars as pl

from ampere_generator.config import ClientsConfig
from ampere_generator.domain.changes import ClientDayResult
from ampere_generator.domain.models import ReferenceAllocator, StoreState
from ampere_generator.domain.schemas import ACTIVE_CLIENTS_SCHEMA, NEW_CLIENTS_SCHEMA, empty_new_clients


def sample_churned_client_refs(
    active_clients: pl.DataFrame,
    config: ClientsConfig,
    rng: np.random.Generator,
) -> pl.Series:
    """Sample a store's client references for churn on one business date.

    Draw a rate from the configured bounds, multiply it by the starting
    population, and drop the fractional part of the count. Select that many
    references without replacement and return a typed Int64 Series, including
    when the count is zero.

    Args:
        active_clients: Client references eligible for churn.
        config: Bounds for the daily churn rate.
        rng: Random generator advanced by sampling.

    Returns:
        Typed series of distinct client references marked for churn.
    """
    population = active_clients.height

    if population == 0:
        return pl.Series("client_ref", [], dtype=pl.Int64)

    minimum, maximum = config.churn_rates
    rate = rng.uniform(minimum, maximum)
    n_churn = int(population * rate)

    if n_churn == 0:
        return pl.Series("client_ref", [], dtype=pl.Int64)

    client_refs = active_clients["client_ref"].to_numpy()

    churned_refs = rng.choice(client_refs, size=n_churn, replace=False)
    return pl.Series("client_ref", churned_refs, dtype=pl.Int64)


def apply_client_churn(
    active_clients: pl.DataFrame,
    churned_client_refs: pl.Series,
) -> pl.DataFrame:
    """Remove churned references from the active population.

    Convert the reference Series into a one-column frame and use it as the right
    side of an anti-join on client_ref. The returned frame keeps the original
    columns and row order of the surviving clients.

    Args:
        active_clients: Current active population frame.
        churned_client_refs: References to exclude from the active population.

    Returns:
        Active client frame retaining input order for the remaining rows.
    """
    churned_clients = churned_client_refs.to_frame()
    return active_clients.join(churned_clients, on="client_ref", how="anti", maintain_order="left")


def simulate_client_day(
    state: StoreState,
    day: date,
    config: ClientsConfig,
    rng: np.random.Generator,
    refs: ReferenceAllocator,
    name_factory: Callable[[], str],
) -> ClientDayResult:
    """Calculate churn, acquisitions, and order eligibility.

    Sample both counts from the starting population and use the allocator and
    name factory to construct new client rows. Apply churn to the starting
    frame, append the active-client fields of new rows, and return both the
    changes and the eligible frame in ClientDayResult.

    Args:
        state: Store state containing the initial active population.
        day: Business date used for new registrations.
        config: Daily churn and acquisition policy.
        rng: Random generator advanced by population sampling.
        refs: Mutable allocator for newly acquired client references.
        name_factory: Callable that supplies names for new clients.

    Returns:
        Churn references, new client rows, and the active population after both
        changes.
    """
    starting_count = state.active_clients.height
    churned_refs = sample_churned_client_refs(state.active_clients, config, rng)
    # Both rates apply to the population at the start of the day.
    acquisition_count = int(starting_count * rng.uniform(*config.acquisition_rates)) if starting_count else 0

    if acquisition_count == 0:
        new_clients = empty_new_clients()
    else:
        new_clients = pl.DataFrame(
            {
                "client_ref": refs.allocate_client_refs(acquisition_count),
                "fullname": [name_factory() for _ in range(acquisition_count)],
                "preferred_store_id": [state.store.id] * acquisition_count,
                "registration_date": [day] * acquisition_count,
            },
            schema=NEW_CLIENTS_SCHEMA,
        )

    survivors = apply_client_churn(state.active_clients, churned_refs)
    eligible_clients = pl.concat([survivors, new_clients.select(ACTIVE_CLIENTS_SCHEMA.names())])
    return ClientDayResult(
        churned_client_refs=churned_refs,
        new_clients=new_clients,
        active_clients=eligible_clients,
    )
