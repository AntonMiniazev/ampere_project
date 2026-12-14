"""Derive reproducible random streams for generator phases.

Separate keys isolate stores, business dates, and phases from one another.
"""

from hashlib import blake2b
from dataclasses import dataclass
from datetime import date
from collections.abc import Callable
import numpy as np


def make_rng(root_seed: int, *parts: str) -> np.random.Generator:
    """Create a reproducible NumPy random generator.

    Args:
        root_seed: Seed shared by the scenario.
        *parts: Ordered keys that identify the random stream.

    Returns:
        An independent generator initialized from the seed and keys.
    """
    digest = blake2b(digest_size=16, person=b"ampere-rng-v1")
    for part in (str(root_seed), *parts):
        encoded = part.encode("utf-8")
        digest.update(len(encoded).to_bytes(4, "little"))
        digest.update(encoded)
    entropy = int.from_bytes(digest.digest(), "little")
    return np.random.default_rng(np.random.SeedSequence(entropy))


def make_client_name_factory(root_seed: int, day: date, store_id: int) -> Callable[[], str]:
    """Create a deterministic name generator for one store and date.

    Args:
        root_seed: Seed shared by the scenario.
        day: Business date for the name stream.
        store_id: Store identifier for the name stream.

    Returns:
        Callable that advances its own stream and returns a client name.
    """
    from faker import Faker

    rng = make_rng(root_seed, day.isoformat(), f"store:{store_id}", "client-names")
    faker = Faker("en_US")
    faker.seed_instance(int(rng.integers(0, 2**32)))
    return faker.name


@dataclass(frozen=True, slots=True)
class StoreDayRandomStreams:
    """Independent random streams for one store and date.

    Attributes:
        clients: Client churn and acquisition stream.
        demand: Order demand and arrival stream.
        orders: Order routing stream.
        baskets: Basket and quantity stream.
        fulfillment: Carryover fulfillment stream.
        fulfillment_current: Current-day fulfillment stream.
        payments: Payment simulation stream.
    """

    clients: np.random.Generator
    demand: np.random.Generator
    orders: np.random.Generator
    baskets: np.random.Generator
    fulfillment: np.random.Generator
    fulfillment_current: np.random.Generator
    payments: np.random.Generator


def make_store_day_streams(root_seed: int, day: date, store_id: int) -> StoreDayRandomStreams:
    """Create independent random streams for one store and date.

    Args:
        root_seed: Seed shared by the scenario.
        day: Business date being simulated.
        store_id: Store identifier being simulated.

    Returns:
        Named NumPy generators ready for the simulation phases.
    """
    store_day = (day.isoformat(), f"store:{store_id}")
    return StoreDayRandomStreams(
        clients=make_rng(root_seed, *store_day, "clients"),
        demand=make_rng(root_seed, *store_day, "demand"),
        orders=make_rng(root_seed, *store_day, "orders"),
        baskets=make_rng(root_seed, *store_day, "baskets"),
        fulfillment=make_rng(root_seed, *store_day, "open-fulfillment"),
        fulfillment_current=make_rng(root_seed, *store_day, "current-fulfillment"),
        payments=make_rng(root_seed, *store_day, "payments"),
    )
