"""Describe ordered logical mutations and store-day simulation outputs.

Mutation frames refer to simulated entities by logical references until the
PostgreSQL writer resolves database IDs.
"""

from enum import StrEnum
from dataclasses import dataclass
from datetime import date

import polars as pl

from ampere_generator.domain.models import StoreState


class Operation(StrEnum):
    """Database operation codes for logical mutations.

    Attributes:
        INSERT: Add new business rows.
        UPDATE: Change existing business rows.
        DELETE: Remove existing business rows.
    """
    INSERT = "I"
    UPDATE = "U"
    DELETE = "D"


@dataclass(frozen=True, slots=True)
class Mutation:
    """A batch of logical changes to a single table.

    Attributes:
        table: Destination business table.
        operation: Operation applied to every row.
        rows: Rows using the operation's logical frame schema.
        phase: Dependency position within one simulated date, including skipped phases.
    """
    table: str
    operation: Operation
    rows: pl.DataFrame
    phase: int = 0


@dataclass(frozen=True, slots=True)
class ClientDayResult:
    """Client changes and eligible population for a store date.

    Attributes:
        churned_client_refs: References to clients who churned.
        new_clients: New client rows awaiting PostgreSQL IDs.
        active_clients: Active population after churn and acquisition.
    """
    churned_client_refs: pl.Series
    new_clients: pl.DataFrame
    active_clients: pl.DataFrame


@dataclass(frozen=True, slots=True)
class StoreDayOrders:
    """Client, order, and basket output for a store date.

    Attributes:
        clients: Client changes and eligible population.
        orders: Priced order headers.
        order_lines: Priced product lines associated with the orders.
    """
    clients: ClientDayResult
    orders: pl.DataFrame
    order_lines: pl.DataFrame


@dataclass(frozen=True, slots=True)
class StoreDayFulfillment:
    """Fulfillment changes and unfinished work for a store date.

    Attributes:
        status_events: Status history rows produced during the date.
        tracking_inserts: New courier assignments.
        tracking_updates: Pickup and delivery updates to existing assignments.
        open_orders: Orders that remain open at the end of the date.
        courier_calendar: Courier availability after scheduling.
    """

    status_events: pl.DataFrame
    tracking_inserts: pl.DataFrame
    tracking_updates: pl.DataFrame
    open_orders: pl.DataFrame
    courier_calendar: pl.DataFrame


@dataclass(frozen=True, slots=True)
class StoreDayPayments:
    """Payment changes and outstanding obligations for a store date.

    Attributes:
        payment_inserts: New payment rows.
        payment_updates: Settlement updates for previously unpaid orders.
        pending_payments: Obligations carried into the next date.
    """

    payment_inserts: pl.DataFrame
    payment_updates: pl.DataFrame
    pending_payments: pl.DataFrame


@dataclass(frozen=True, slots=True)
class StoreDayResult:
    """Logical writes and resulting state for a store date.

    Attributes:
        business_date: Date being simulated.
        mutations: Mutations in dependency order.
        next_state: Store state for the next date.
    """

    business_date: date
    mutations: tuple[Mutation, ...]
    next_state: StoreState
