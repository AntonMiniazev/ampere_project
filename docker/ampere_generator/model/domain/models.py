"""Represent stores, simulation state, and run boundaries.

The reference allocator assigns temporary IDs to new entities before the writer
receives their PostgreSQL IDs.
"""

from dataclasses import dataclass, field
from datetime import date

import polars as pl


@dataclass(frozen=True, slots=True)
class Store:
    """A store and its delivery territory.

    Attributes:
        id: Persisted store identifier.
        name: Display name.
        city: City served by the store.
        zone_ids: Delivery zone IDs assigned to the store.
    """
    id: int
    name: str
    city: str
    zone_ids: tuple[int, ...]

    def __post_init__(self) -> None:
        """Validate the store ID, descriptive fields, and zone identifiers."""
        if not isinstance(self.id, int):
            raise TypeError("id must be an integer")
        if not isinstance(self.name, str):
            raise TypeError("name must be a string")
        if not isinstance(self.city, str):
            raise TypeError("city must be a string")
        if not isinstance(self.zone_ids, tuple):
            raise TypeError("zone_ids must be a tuple")
        if not all(isinstance(zone_id, int) for zone_id in self.zone_ids):
            raise TypeError("zone_ids must contain only integers")

        if not self.id or not self.zone_ids or not self.name or not self.city:
            raise ValueError("All fields must be provided")


@dataclass(slots=True)
class StoreState:
    """The reference data and unfinished work for one store.

    Attributes:
        store: Store identity and delivery zones.
        active_clients: Eligible client frame.
        assortment: Store product assortment and prices.
        couriers: Courier reference data.
        open_orders: Orders awaiting further fulfillment.
        pending_payments: Payments awaiting settlement.
        courier_calendar: Current courier shift and availability data.
    """
    store: Store
    active_clients: pl.DataFrame
    assortment: pl.DataFrame
    couriers: pl.DataFrame
    open_orders: pl.DataFrame
    pending_payments: pl.DataFrame
    courier_calendar: pl.DataFrame


@dataclass(frozen=True, slots=True)
class RunSpec:
    """An inclusive generation request.

    Attributes:
        start_date: First business date.
        end_date: Last business date.
        seed: Optional seed for reproducible simulation.
        request_id: Optional identity for a supplemental daily request.
    """
    start_date: date
    end_date: date
    seed: int | None = None
    request_id: str | None = None

    def __post_init__(self) -> None:
        """Validate the date range and optional request metadata."""
        if not isinstance(self.start_date, date) or not isinstance(self.end_date, date):
            raise TypeError("start_date and end_date must be datetime.date instances")
        if self.start_date > self.end_date:
            raise ValueError("start_date must be on or before end_date")
        if not isinstance(self.seed, (int, type(None))):
            raise TypeError("seed must be an integer or None")
        if not isinstance(self.request_id, (str, type(None))):
            raise TypeError("request_id must be a string or None")


@dataclass(frozen=True, slots=True)
class ChunkSpec:
    """Inclusive business-date bounds for one backfill transaction.

    Attributes:
        start_date: First date in the period.
        end_date: Last date in the period.
    """

    start_date: date
    end_date: date


@dataclass(slots=True)
class ReferenceAllocator:
    """Independent sequences of temporary client and order references."""
    _next_client_ref: int = field(default=-1, init=False)
    _next_order_ref: int = field(default=-1, init=False)

    def allocate_client_refs(self, count: int) -> range:
        """Allocate temporary client references and advance the client counter.

        Args:
            count: Number of references to allocate.

        Returns:
            Range of distinct negative references, or an empty range for zero.
        """
        if count < 0:
            raise ValueError("Client reference count must be non-negative")

        start = self._next_client_ref
        stop = start - count
        self._next_client_ref = stop
        return range(start, stop, -1)

    def allocate_order_refs(self, count: int) -> range:
        """Allocate temporary order references and advance the order counter.

        Args:
            count: Number of references to allocate.

        Returns:
            Range of distinct negative references, or an empty range for zero.
        """
        if count < 0:
            raise ValueError("Order reference count must be non-negative")

        start = self._next_order_ref
        stop = start - count
        self._next_order_ref = stop
        return range(start, stop, -1)
