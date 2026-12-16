"""Load initial source dictionaries from packaged CSV files.

CSV values are converted to the Python dates, decimals, and scalar types
required by the seed tables.
"""

import csv
from collections.abc import Callable
from datetime import date, datetime
from decimal import Decimal
from importlib.resources import files

from ampere_bootstrap.domain.seed import SeedFrames, SeedValue


def _date(value: str) -> date | None:
    """Parse a day-first CSV date or return None for a blank field."""
    return datetime.strptime(value, "%d/%m/%Y").date() if value else None


FIELDS: dict[str, Callable[[str], SeedValue]] = {
    "id": int,
    "store_id": int,
    "product_id": int,
    "category_id": int,
    "zone_id": int,
    "delivery_type_id": int,
    "price": Decimal,
    "chance": Decimal,
    "avg_cost": Decimal,
    "tariff": Decimal,
    "valid_from": _date,
    "valid_to": _date,
}
CATALOG_TABLES = (
    "stores",
    "zones",
    "product_categories",
    "products",
    "costing",
    "delivery_type",
    "delivery_costing",
    "order_statuses",
)


def load_catalog() -> SeedFrames:
    """Load the packaged seed dictionaries.

    Returns:
        A mapping from table names to rows with typed dates, decimals, and
        identifiers.

    Raises:
        OSError: A packaged CSV file cannot be read.
        ValueError: A date or integer field cannot be parsed.
        InvalidOperation: A decimal field cannot be parsed.
    """
    root = files("ampere_bootstrap.seed.dictionaries")
    catalog: SeedFrames = {}
    for name in CATALOG_TABLES:
        with root.joinpath(f"{name}.csv").open(encoding="utf-8-sig", newline="") as file:
            catalog[name] = [
                {key: FIELDS.get(key, str)(value) for key, value in row.items()} for row in csv.DictReader(file)
            ]
    return catalog
