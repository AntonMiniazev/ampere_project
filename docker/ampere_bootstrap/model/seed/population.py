"""Build initial customer, courier, and store assortment rows.

The seed policy controls population sizes and independent random streams.
"""

from collections import defaultdict
from datetime import timedelta
from random import Random

from faker import Faker

from ampere_bootstrap.config import BootstrapPolicy
from ampere_bootstrap.domain.seed import SeedFrames


def _identity_stream(seed: int, label: str) -> tuple[Random, Faker]:
    """Return a tuple of independently seeded numeric and name generators.

    Args:
        seed: Root seed for the bootstrap.
        label: Stable label identifying the population stream.
    """
    rng = Random(f"{seed}:{label}")
    names = Faker("en_US")
    names.seed_instance(rng.getrandbits(64))
    return rng, names


def build_seed_rows(policy: BootstrapPolicy, catalog: SeedFrames) -> SeedFrames:
    """Generate initial population and assortment rows.

    Args:
        policy: Seed counts, start date, and randomization settings.
        catalog: Reference rows loaded from the packaged dictionaries.

    Returns:
        Catalog rows with initial clients, couriers, and store assortments.

    Raises:
        ValueError: Required stores or products are missing, or delivery types
            lack weights.
    """
    store_ids = sorted(row["id"] for row in catalog["stores"])
    delivery_ids = sorted(row["id"] for row in catalog["delivery_type"])
    if not store_ids or set(delivery_ids) != policy.delivery_type_weights.keys():
        raise ValueError("The seed catalog requires stores and a weight for each delivery type")

    products_by_category = defaultdict(list)
    for row in catalog["products"]:
        products_by_category[row["category_id"]].append(row["id"])
    if not products_by_category:
        raise ValueError("The seed catalog requires products")

    assortment_rng = Random(f"{policy.root_seed}:assortment")
    assortment = []
    for store_id in store_ids:
        for category_id in sorted(products_by_category):
            product_ids = sorted(products_by_category[category_id])
            max_removed = min(policy.assortment_max_removed_per_category, len(product_ids) - 1)
            removed = assortment_rng.randint(1, max_removed) if max_removed else 0
            selected = sorted(assortment_rng.sample(product_ids, k=len(product_ids) - removed))
            assortment.extend({"product_id": product_id, "store_id": store_id} for product_id in selected)

    client_rng, client_names = _identity_stream(policy.root_seed, "clients")
    clients = [
        {
            "fullname": f"{client_names.first_name()} {client_names.last_name()}",
            "preferred_store_id": client_rng.choice(store_ids),
            "registration_date": policy.project_start_date
            - timedelta(days=client_rng.randint(0, policy.registration_lookback_days)),
            "churned": False,
        }
        for _ in range(policy.n_of_init_clients)
    ]
    courier_rng, courier_names = _identity_stream(policy.root_seed, "couriers")
    # Random.choices sums the weights, so scale first to avoid overflowing finite inputs.
    weight_scale = max(policy.delivery_type_weights.values())
    weights = [policy.delivery_type_weights[delivery_id] / weight_scale for delivery_id in delivery_ids]
    couriers = [
        {
            "id": courier_id,
            "fullname": f"{courier_names.first_name()} {courier_names.last_name()}"[:50],
            "store_id": courier_rng.choice(store_ids),
            "delivery_type_id": courier_rng.choices(delivery_ids, weights=weights)[0],
            "created_at": policy.project_start_date
            - timedelta(days=courier_rng.randint(0, policy.registration_lookback_days)),
            "active_flag": True,
        }
        for courier_id in range(1, policy.n_delivery_resource + 1)
    ]
    return {**catalog, "clients": clients, "delivery_resource": couriers, "assortment": assortment}
