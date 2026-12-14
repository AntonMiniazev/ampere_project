"""Version PostgreSQL catalog prices and costs at a business-date boundary."""

from collections.abc import Mapping, Sequence
from datetime import date
from decimal import Decimal
from typing import Any

from numpy.random import Generator
from sqlalchemy import Date, Integer, Numeric, bindparam, column, func, inspect, select, table
from sqlalchemy.engine import Connection
from sqlalchemy.sql.elements import ColumnElement
from sqlalchemy.sql.selectable import TableClause

from ampere_generator.utils.random import make_rng

MAX_CATALOG_AMOUNT = Decimal("99999999.99")
MAX_RELATIVE_CHANGE = Decimal("0.005")


def apply_inflation(connection: Connection, schema: str, day: date, root_seed: int) -> dict[str, int]:
    """Version selected prices and costs in the caller's write transaction.

    Args:
        connection: Connection in the locked generation transaction.
        schema: Schema containing the v2 catalog.
        day: Business date on which new values become effective.
        root_seed: Scenario seed used to derive separate catalog streams.

    Returns:
        Number of PostgreSQL rows changed in each catalog table.
    """
    preparer = connection.dialect.identifier_preparer
    qualified_schema = preparer.quote_schema(schema)
    connection.exec_driver_sql(
        f"LOCK TABLE {qualified_schema}.products, {qualified_schema}.costing IN SHARE ROW EXCLUSIVE MODE"
    )
    columns = inspect(connection).get_columns("products", schema=schema)
    if not any(item["name"] == "product_key" for item in columns):
        connection.exec_driver_sql(
            f"ALTER TABLE {qualified_schema}.products ADD COLUMN product_key integer "
            f"REFERENCES {qualified_schema}.products (id)"
        )

    assortment = table("assortment", column("product_id"), column("store_id"), schema=schema)
    products = table(
        "products",
        column("id", Integer()),
        column("product_key", Integer()),
        column("product_name"),
        column("price", Numeric(10, 2)),
        column("unit_type"),
        column("category_id"),
        column("chance", Numeric(4, 2)),
        column("valid_from", Date()),
        column("valid_to", Date()),
        schema=schema,
    )
    costing = table(
        "costing",
        column("product_id", Integer()),
        column("store_id", Integer()),
        column("avg_cost", Numeric(10, 2)),
        column("valid_from", Date()),
        column("valid_to", Date()),
        schema=schema,
    )
    product_key = func.coalesce(products.c.product_key, products.c.id)
    product_rows = connection.execute(
        select(products)
        .where(_valid_on(products, day), product_key.in_(select(assortment.c.product_id)))
        .order_by(product_key)
    ).mappings().all()
    active_product_keys = [row["product_key"] or row["id"] for row in product_rows]
    if len(active_product_keys) != len(set(active_product_keys)):
        raise ValueError("The assortment contains overlapping product price versions")

    cost_rows = connection.execute(
        select(costing)
        .where(
            _valid_on(costing, day),
            costing.c.product_id.in_(active_product_keys),
            select(assortment.c.product_id)
            .where(
                assortment.c.product_id == costing.c.product_id,
                assortment.c.store_id == costing.c.store_id,
            )
            .exists(),
        )
        .order_by(costing.c.product_id, costing.c.store_id)
    ).mappings().all()
    cost_keys = [(row["product_id"], row["store_id"]) for row in cost_rows]
    if len(cost_keys) != len(set(cost_keys)):
        raise ValueError("The assortment contains overlapping product cost versions")

    price_rng = make_rng(root_seed, day.isoformat(), "inflation", "products")
    cost_rng = make_rng(root_seed, day.isoformat(), "inflation", "costing")
    selected_prices = _sample_keys(set(active_product_keys), price_rng)
    selected_costs = _sample_keys({row["product_id"] for row in cost_rows}, cost_rng)
    return {
        "products": _write_revisions(
            connection, products, day, "price", ("id",),
            [row for row in product_rows if (row["product_key"] or row["id"]) in selected_prices],
            price_rng,
        ),
        "costing": _write_revisions(
            connection, costing, day, "avg_cost", ("product_id", "store_id", "valid_from"),
            [row for row in cost_rows if row["product_id"] in selected_costs],
            cost_rng,
        ),
    }


def _valid_on(target: TableClause, day: date) -> ColumnElement[bool]:
    """Match a day's effective versions using an exclusive end date."""
    return (target.c.valid_from <= day) & (target.c.valid_to.is_(None) | (target.c.valid_to > day))


def _sample_keys(keys: set[int], rng: Generator) -> set[int]:
    """Sample an integer count within 25–50% of the eligible product keys."""
    low, high = (len(keys) + 3) // 4, len(keys) // 2
    if high < low or not high:
        return set()
    count = int(rng.integers(low, high + 1))
    return set(rng.choice(sorted(keys), size=count, replace=False).tolist())


def _write_revisions(
    connection: Connection,
    target: TableClause,
    day: date,
    amount_column: str,
    keys: tuple[str, ...],
    rows: Sequence[Mapping[str, Any]],
    rng: Generator,
) -> int:
    """Close changed versions and insert new values effective on this date.

    A date-precision row that already starts on this date is updated in place.
    Closing it would create an empty validity interval. Equal amounts create no
    writes and carry their existing version forward.

    Args:
        connection: Connection holding the catalog write locks.
        target: Product or costing table.
        day: Effective start date of the new values.
        amount_column: Column containing the price or cost.
        keys: Columns that uniquely identify each stored version.
        rows: Date-effective rows chosen for the update.
        rng: Random stream used to draw bounded changes in cents.

    Returns:
        Count of inserts and updates applied to the table.
    """
    identity = target.update().where(*(target.c[key] == bindparam(f"old_{key}") for key in keys))
    closing = []
    inserts = []
    same_day = []
    next_id = 0
    for row in rows:
        amount = row[amount_column]
        cent_limit = int(amount * MAX_RELATIVE_CHANGE * 100)
        if cent_limit <= 0:
            continue
        cent_headroom = min(cent_limit, int((MAX_CATALOG_AMOUNT - amount) * 100))
        delta = int(rng.integers(-cent_limit, cent_headroom + 1))
        if not delta:
            continue
        adjusted = amount + Decimal(delta).scaleb(-2)
        old_key = {f"old_{key}": row[key] for key in keys}
        if row["valid_from"] == day:
            same_day.append({**old_key, "new_amount": adjusted})
            continue
        closing.append(old_key)
        new_row = {**row, amount_column: adjusted, "valid_from": day}
        if target.name == "products":
            if not next_id:
                next_id = connection.scalar(select(func.max(target.c.id)))
            next_id += 1
            new_row.update(id=next_id, product_key=row["product_key"] or row["id"])
        inserts.append(new_row)

    if same_day:
        connection.execute(identity.values({amount_column: bindparam("new_amount")}), same_day)
    if closing:
        connection.execute(identity.values(valid_to=day), closing)
        connection.execute(target.insert(), inserts)
    return len(same_day) + len(closing) + len(inserts)
