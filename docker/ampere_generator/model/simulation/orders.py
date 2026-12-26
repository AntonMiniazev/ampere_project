"""Coordinate the simulation phases for one store and business date.

The returned logical mutations are ready for the persistence layer to apply in
dependency order.
"""

from collections.abc import Callable, Mapping
from dataclasses import replace
from datetime import date, datetime

import numpy as np
import polars as pl

from ampere_generator.config import GeneratorConfig, OrderRoutingConfig
from ampere_generator.domain.changes import (
    Mutation,
    Operation,
    StoreDayFulfillment,
    StoreDayOrders,
    StoreDayPayments,
    StoreDayResult,
)
from ampere_generator.domain.models import ReferenceAllocator, Store, StoreState
from ampere_generator.domain.schemas import ORDER_HEADERS_SCHEMA, PRICED_ORDERS_SCHEMA, empty_order_headers
from ampere_generator.simulation.basket import build_basket_selections, build_order_lines
from ampere_generator.simulation.clients import simulate_client_day
from ampere_generator.simulation.demand import generate_demand
from ampere_generator.simulation.fulfillment import fulfill_store_day
from ampere_generator.simulation.payments import advance_store_day_payments, payment_mutations
from ampere_generator.simulation.tracking import ASSIGNED, DELIVERED, PICKED_UP, delivery_tracking_mutations
from ampere_generator.utils.random import StoreDayRandomStreams


def build_order_headers(
    demand: pl.DataFrame,
    store: Store,
    routing: OrderRoutingConfig,
    rng: np.random.Generator,
    refs: ReferenceAllocator,
) -> pl.DataFrame:
    """Create order headers from a store's demand rows.

    Allocate a batch of temporary order references and sample zones, order
    sources, and delivery types from the supplied routing inputs. Copy the
    original arrival fields into a typed frame in demand order and leave courier
    assignment for fulfillment.

    Args:
        demand: Store demand rows in arrival order.
        store: Store receiving the orders.
        routing: Weighted source and delivery choices.
        rng: Random generator advanced by routing choices.
        refs: Mutable allocator for new order references.

    Returns:
        Typed logical order headers ready for basket pricing.
    """
    count = demand.height
    if count == 0:
        return empty_order_headers()

    order_refs = refs.allocate_order_refs(count)
    zones = rng.choice(store.zone_ids, size=count)
    sources = rng.choice(routing.sources.ids, size=count, p=routing.sources.weights)
    delivery_types = rng.choice(routing.delivery_types.ids, size=count, p=routing.delivery_types.weights)
    return pl.DataFrame(
        {
            "order_ref": order_refs,
            "client_ref": demand["client_ref"],
            "store_id": demand["store_id"],
            "order_zone_id": zones,
            "order_date": demand["order_date"],
            "arrival_at": demand["arrival_at"],
            "order_source_id": sources,
            "delivery_type_id": delivery_types,
            "courier_id": [None] * count,
        },
        schema=ORDER_HEADERS_SCHEMA,
    )


def generate_store_day_orders(
    state: StoreState,
    day: date,
    config: GeneratorConfig,
    routing: OrderRoutingConfig,
    rngs: StoreDayRandomStreams,
    refs: ReferenceAllocator,
    name_factory: Callable[[], str],
    *,
    arrival_start_hour: int,
    arrival_end_hour: int,
    basket_chunk_size: int,
    resume_at: datetime | None = None,
) -> StoreDayOrders:
    """Generate one store day's client changes, priced orders, and basket lines.

    Run simulate_client_day before generate_demand so only eligible clients can
    place new orders, then build headers and sample and price baskets. Left-join
    one total per order, preserve arrival order, and return the three outputs in
    StoreDayOrders.

    Args:
        state: Store state containing the eligible population and assortment.
        day: Business date to generate.
        config: Client, order, basket, and execution policy.
        routing: Weighted source and delivery choices.
        rngs: Random streams advanced by the generation phases.
        refs: Mutable allocator for new clients and orders.
        name_factory: Callable that supplies names for new clients.
        arrival_start_hour: First hour for arrivals, inclusive.
        arrival_end_hour: Hour at which arrivals stop, exclusive.
        basket_chunk_size: Number of orders processed together during basket
            selection.
        resume_at: Optional earliest time for supplemental orders.

    Returns:
        Client changes, priced order headers, and priced basket lines.
    """
    client_day = simulate_client_day(state, day, config.clients, rngs.clients, refs, name_factory)
    demand_day = generate_demand(
        client_day.active_clients,
        state.store,
        day,
        config.orders,
        rngs.demand,
        arrival_start_hour=arrival_start_hour,
        arrival_end_hour=arrival_end_hour,
        resume_at=resume_at,
    )
    headers = build_order_headers(demand_day, state.store, routing, rngs.orders, refs)
    selections = build_basket_selections(
        headers, state.assortment, config.basket, rngs.baskets, chunk_size=basket_chunk_size
    )
    lines, totals = build_order_lines(selections, config.basket, rngs.baskets)

    orders = headers.join(totals, on="order_ref", how="left", validate="1:1", maintain_order="left")
    if orders["total_amount"].null_count():
        raise ValueError("Every generated order must have a basket total")

    return StoreDayOrders(
        clients=client_day,
        orders=orders.select(PRICED_ORDERS_SCHEMA.names()),
        order_lines=lines,
    )


def simulate_store_day(
    state: StoreState,
    day: date,
    config: GeneratorConfig,
    routing: OrderRoutingConfig,
    rngs: StoreDayRandomStreams,
    refs: ReferenceAllocator,
    name_factory: Callable[[], str],
    *,
    arrival_start_hour: int,
    arrival_end_hour: int,
    basket_chunk_size: int,
    packing_seconds: int,
    service_seconds: int,
    status_ids: Mapping[str, int],
    payment_method: str,
    settlement_delay_days: int,
    resume_at: datetime | None = None,
) -> StoreDayResult:
    """Simulate business changes for one store and date.

    Generate priced orders, advance prior and new fulfillment, and feed occurred
    delivery events into payment settlement even if there are no new orders.
    Build the ordered logical mutations and return them with a fresh store state
    carrying eligible clients, open orders, pending payments, and updated
    courier availability.

    Args:
        state: Store state at the date or supplemental request boundary.
        day: Business date to simulate.
        config: Validated simulation policy.
        routing: Weighted source and delivery choices.
        rngs: Random streams advanced by the simulation phases.
        refs: Mutable allocator for temporary client and order references.
        name_factory: Callable that supplies names for new clients.
        arrival_start_hour: First hour for arrivals, inclusive.
        arrival_end_hour: Hour at which arrivals stop, exclusive.
        basket_chunk_size: Number of orders processed together during basket
            selection.
        packing_seconds: Packing duration per order in seconds.
        service_seconds: Most likely assignment-to-delivery duration in seconds.
        status_ids: Source lifecycle IDs keyed by status name.
        payment_method: Method assigned to new payments.
        settlement_delay_days: Days from order creation to planned payment.
        resume_at: Optional earliest time for supplemental activity.

    Returns:
        Ordered logical mutations and the store state for the following date.
    """
    orders = generate_store_day_orders(
        state,
        day,
        config,
        routing,
        rngs,
        refs,
        name_factory,
        arrival_start_hour=arrival_start_hour,
        arrival_end_hour=arrival_end_hour,
        basket_chunk_size=basket_chunk_size,
        resume_at=resume_at,
    )
    fulfillment = fulfill_store_day(
        state,
        orders.orders,
        day,
        packing_seconds=packing_seconds,
        service_seconds=service_seconds,
        prior_rng=rngs.fulfillment,
        current_rng=rngs.fulfillment_current,
        status_ids=status_ids,
        resume_at=resume_at,
    )
    payments = advance_store_day_payments(
        orders.orders,
        state.pending_payments,
        fulfillment.status_events,
        day,
        delivered_status_id=status_ids["delivered"],
        method=payment_method,
        settlement_delay_days=settlement_delay_days,
    )
    next_state = replace(
        state,
        active_clients=orders.clients.active_clients,
        open_orders=fulfillment.open_orders,
        pending_payments=payments.pending_payments,
        courier_calendar=fulfillment.courier_calendar,
    )
    return StoreDayResult(day, _store_day_mutations(day, orders, fulfillment, payments, status_ids), next_state)


def _store_day_mutations(
    day: date,
    orders: StoreDayOrders,
    fulfillment: StoreDayFulfillment,
    payments: StoreDayPayments,
    status_ids: Mapping[str, int],
) -> tuple[Mutation, ...]:
    """Arrange the phase outputs into dependency-ordered mutations.

    Add churn fields to client writes and place client and order inserts before
    their dependent rows. Use the tracking and payment helpers to preserve
    distinct operations. Write packing before tracking, then record On delivery
    and Delivered after their corresponding tracking updates. Omit empty mutations.

    Args:
        day: Business date attached to the changes.
        orders: Client changes and newly priced orders and lines.
        fulfillment: Tracking and status changes generated for the date.
        payments: Payment inserts and updates for the date.
        status_ids: Source lifecycle IDs keyed by status name.

    Returns:
        Tuple of nonempty mutations in dependency order.
    """
    churned = orders.clients.churned_client_refs.to_frame().with_columns(
        churned=pl.lit(True), updated_at=pl.lit(day, dtype=pl.Date)
    )
    acquired = orders.clients.new_clients.with_columns(churned=pl.lit(False))
    tracking = delivery_tracking_mutations(fulfillment.tracking_inserts, fulfillment.tracking_updates)
    on_delivery = pl.col("order_status_id") == status_ids["on delivery"]
    delivered = pl.col("order_status_id") == status_ids["delivered"]
    # Fixed slots keep the same milestone aligned when a store skips a phase.
    milestones = {m.rows["status"][0]: m for m in tracking}
    payment_changes = {m.operation: m for m in payment_mutations(payments.payment_inserts, payments.payment_updates)}
    mutations = (
        Mutation("clients", Operation.UPDATE, churned),
        Mutation("clients", Operation.INSERT, acquired),
        Mutation("orders", Operation.INSERT, orders.orders),
        Mutation("order_product", Operation.INSERT, orders.order_lines),
        Mutation(
            "order_status_history", Operation.INSERT, fulfillment.status_events.filter(~(on_delivery | delivered))
        ),
        milestones.get(ASSIGNED),
        milestones.get(PICKED_UP),
        Mutation("order_status_history", Operation.INSERT, fulfillment.status_events.filter(on_delivery)),
        milestones.get(DELIVERED),
        Mutation("order_status_history", Operation.INSERT, fulfillment.status_events.filter(delivered)),
        payment_changes.get(Operation.INSERT),
        payment_changes.get(Operation.UPDATE),
    )
    return tuple(
        replace(mutation, phase=phase)
        for phase, mutation in enumerate(mutations)
        if mutation is not None and not mutation.rows.is_empty()
    )
