"""Compute Silver keys and Gold month invalidations from fixed publications."""

from __future__ import annotations

from catalog import CONTRACT, ident, pinned_sql, relation

BRONZE = "iceberg_bronze.bronze"
OLD = "previous_silver"
FACTS = (
    "fact_orders",
    "fact_order_product",
    "fact_order_status_history",
    "fact_payments",
    "fact_delivery_tracking",
)
CHILDREN = ("order_product", "order_status_history", "payments", "delivery_tracking")


def prepare_changed_rows(con, previous: dict, current: dict) -> set[str]:
    """Read net old and new images between the published Iceberg snapshots."""
    con.execute("CREATE SCHEMA silver_control")
    expected = {spec.name for spec in CONTRACT.layer_tables("ampere_bronze")}
    if set(previous) != expected or set(current) != expected:
        raise ValueError("Incomplete Bronze snapshot boundary")
    changed = set()
    for table in sorted(expected):
        target = relation("ampere_work", "silver_control", table)
        before, after = previous[table], current[table]
        if before["uuid"] != after["uuid"]:
            raise RuntimeError(f"Bronze {table} was recreated. Rebuild Silver.")
        latest = f"SELECT * FROM {BRONZE}.{ident(table)}"
        if before["snapshot_id"] == after["snapshot_id"]:
            con.execute(f"CREATE TABLE {target} AS {latest} LIMIT 0")
            continue
        remote = relation("published_input", "ampere_bronze", table)
        older = pinned_sql(con, remote, before)
        key_columns = tuple(map(ident, CONTRACT.table("ampere_raw", table).ingestion["entity_keys"]))
        keys = ", ".join(key_columns)
        first_key = key_columns[0]
        # Whole-row equality suppresses unchanged rows carried over by rewrites.
        # Each snapshot has one row per physical key. A changed key emits both images.
        con.execute(f"""
            CREATE TABLE {target} AS
            SELECT unnest(image)
            FROM (
                SELECT unnest([
                    CASE WHEN older.{first_key} IS NOT NULL THEN older END,
                    CASE WHEN newer.{first_key} IS NOT NULL THEN newer END
                ]) AS image
                FROM ({older}) AS older FULL JOIN ({latest}) AS newer USING ({keys})
                WHERE older IS DISTINCT FROM newer
            )
            WHERE image IS NOT NULL
        """)
        if con.execute(f"SELECT EXISTS (SELECT 1 FROM {target})").fetchone()[0]:
            changed.add(table)
    return changed


def prepare_previous_silver(con, previous: dict) -> None:
    """Bind readers to the preceding Silver publication, despite partial retries."""
    con.execute(f"CREATE SCHEMA {OLD}")
    for name, version in previous["tables"].items():
        remote = relation("silver_before", "ampere_silver", name)
        con.execute(f"CREATE VIEW {OLD}.{ident(name)} AS {pinned_sql(con, remote, version)}")


def write_affected_ids(con, changed: set[str]) -> None:
    """Select order IDs impacted by changed facts and current dependency joins."""
    paths = []
    if "orders" in changed:
        paths.append("SELECT id FROM silver_control.orders")
    for child in CHILDREN:
        if child in changed:
            paths.append(f"SELECT order_id FROM silver_control.{child}")
    for table, on in {
        "stores": "orders.store_id = delta.id",
        "zones": "orders.order_zone_id = delta.id OR orders.preferred_zone_id_at_order = delta.id OR orders.store_id = delta.store_id",
        "delivery_type": "orders.delivery_type_id = delta.id",
    }.items():
        if table in changed:
            paths.append(
                f"SELECT orders.id FROM {BRONZE}.orders AS orders "
                f"JOIN silver_control.{table} AS delta ON {on}"
            )
    if changed & {"product_categories", "products"}:
        paths.append(f"""
            WITH changed_products AS (
                SELECT id FROM silver_control.products
                UNION
                SELECT products.id FROM {BRONZE}.products AS products
                JOIN silver_control.products AS delta
                  ON coalesce(products.product_key, products.id) = coalesce(delta.product_key, delta.id)
                UNION
                SELECT products.id FROM {BRONZE}.products AS products
                JOIN silver_control.product_categories AS delta ON products.category_id = delta.id
            )
            SELECT lines.order_id FROM {BRONZE}.order_product AS lines
            JOIN changed_products AS products ON lines.product_id = products.id
        """)
    if "costing" in changed:
        paths.append(f"""
            SELECT lines.order_id FROM {BRONZE}.order_product AS lines
            JOIN {BRONZE}.orders AS orders ON orders.id = lines.order_id
            JOIN silver_control.costing AS delta
              ON delta.product_id = lines.product_id AND delta.store_id = orders.store_id
             AND orders.order_date >= delta.valid_from
             AND (delta.valid_to IS NULL OR orders.order_date < delta.valid_to)
        """)
    if "order_statuses" in changed:
        paths.append(f"""
            SELECT history.order_id FROM {BRONZE}.order_status_history AS history
            JOIN silver_control.order_statuses AS delta ON delta.id = history.order_status_id
        """)
    if changed & {"delivery_resource", "delivery_type"}:
        paths.append(f"""
            WITH couriers AS (
                SELECT id FROM silver_control.delivery_resource
                UNION
                SELECT resource.id FROM {BRONZE}.delivery_resource AS resource
                JOIN silver_control.delivery_type AS delta ON delta.id = resource.delivery_type_id
            )
            SELECT tracking.order_id FROM {BRONZE}.delivery_tracking AS tracking
            JOIN couriers ON tracking.courier_id = couriers.id
        """)
    if "delivery_costing" in changed:
        paths.append(f"""
            WITH changed_zones AS (
                SELECT zone_id FROM silver_control.delivery_costing
            ), changed_stores AS (
                SELECT zones.store_id FROM {BRONZE}.zones AS zones
                JOIN changed_zones AS delta ON delta.zone_id = zones.id
                UNION
                SELECT zones.store_id FROM silver_control.zones AS zones
                JOIN changed_zones AS delta ON delta.zone_id = zones.id
            )
            SELECT orders.id FROM {BRONZE}.orders AS orders
            JOIN changed_stores AS delta ON delta.store_id = orders.store_id
        """)
    # Re-enrichment of a Silver order with its client's current churn flag
    # does not change Gold order metrics. Lifecycle changes invalidate months
    # separately from the order IDs affected by fact and other dimension changes.
    query = " UNION ALL ".join(f"({path})" for path in paths) or "SELECT NULL WHERE false"
    client_orders = (
        f"SELECT orders.id AS order_id, false AS update_gold FROM {BRONZE}.orders AS orders "
        "JOIN silver_control.clients AS delta ON orders.client_id = delta.id"
        if "clients" in changed else "SELECT NULL, false WHERE false"
    )
    con.execute(
        "CREATE TABLE silver_control.affected_order_ids AS "
        "SELECT order_id::INTEGER AS order_id, bool_or(update_gold) AS update_gold "
        f"FROM (SELECT order_id, true AS update_gold FROM ({query}) AS order_changes(order_id) "
        f"UNION ALL {client_orders}) AS affected WHERE order_id IS NOT NULL GROUP BY order_id"
    )


def client_transition_dates() -> str:
    """Compare only lifecycle state so churn cannot invalidate registration months."""
    return f"""
    WITH changed_ids AS (
        SELECT DISTINCT id FROM ampere_work.silver_control.clients
    ),
    before_state AS (
        SELECT old.client_id AS id, old.preferred_store_id, old.registration_date,
               CASE WHEN old.is_churned THEN old.updated_at END AS churn_date
        FROM {OLD}.dim_clients AS old JOIN changed_ids ON old.client_id = changed_ids.id
    ),
    after_state AS (
        SELECT now.id, now.preferred_store_id, now.registration_date,
               CASE WHEN now.churned THEN now.updated_at END AS churn_date
        FROM {BRONZE}.clients AS now JOIN changed_ids ON now.id = changed_ids.id
    ),
    lifecycle AS (
        SELECT before_state.registration_date AS old_registration,
               after_state.registration_date AS new_registration,
               before_state.churn_date AS old_churn,
               after_state.churn_date AS new_churn,
               before_state.preferred_store_id IS DISTINCT FROM after_state.preferred_store_id AS store_changed
        FROM before_state FULL JOIN after_state USING (id)
    )
    SELECT least(old_registration, new_registration) AS day
    FROM lifecycle
    WHERE store_changed OR old_registration IS DISTINCT FROM new_registration
    UNION ALL
    SELECT least(old_churn, new_churn) AS day
    FROM lifecycle
    WHERE old_churn IS DISTINCT FROM new_churn
    """


def gold_months(con, changed: set[str]) -> list[str]:
    """Include the original months and downstream dates touched by lifecycle changes."""
    selected = [
        """SELECT orders.order_date AS day FROM staged.silver.fact_orders AS orders
           JOIN ampere_work.silver_control.affected_order_ids AS affected USING (order_id)
           WHERE affected.update_gold""",
        f"""
        SELECT previous.order_date AS day
        FROM {OLD}.fact_orders AS previous
        JOIN ampere_work.silver_control.affected_order_ids AS affected USING (order_id)
        WHERE affected.update_gold
        """,
        f"""
        WITH changed_budget AS (
            (SELECT * FROM staged.silver.budget_orders_sales
             EXCEPT SELECT * FROM {OLD}.budget_orders_sales)
            UNION ALL
            (SELECT * FROM {OLD}.budget_orders_sales
             EXCEPT SELECT * FROM staged.silver.budget_orders_sales)
        )
        SELECT budget_date AS day FROM changed_budget
        """,
    ]
    if changed & {"stores", "clients"}:
        # Client enrollment and churn affect future month-start balances.
        # A store change also alters Gold's month/store grid.
        client_start = (
            "(SELECT min(day) FROM ({}) AS transitions)".format(client_transition_dates())
            if "stores" not in changed
            else "DATE '0001-01-01'"
        )
        selected.append(f"""
            WITH timeline AS (
                SELECT order_date AS day FROM {BRONZE}.orders
                UNION ALL SELECT order_date FROM {OLD}.fact_orders
                UNION ALL SELECT budget_date FROM staged.silver.budget_orders_sales
                UNION ALL SELECT budget_date FROM {OLD}.budget_orders_sales
                UNION ALL SELECT registration_date FROM {BRONZE}.clients
                UNION ALL SELECT updated_at FROM {BRONZE}.clients WHERE churned
                UNION ALL SELECT effective_from FROM {OLD}.dim_client_preference_history
                UNION ALL SELECT registration_date FROM ampere_work.silver_control.clients
                UNION ALL SELECT updated_at FROM ampere_work.silver_control.clients WHERE churned
            )
            SELECT day FROM timeline WHERE date_trunc('month', day) >= date_trunc('month', {client_start})
        """)
    union = " UNION ALL ".join(f"({query})" for query in selected)
    return [
        value.isoformat()
        for (value,) in con.execute(
            f"SELECT DISTINCT date_trunc('month', day)::DATE AS month FROM ({union}) "
            "WHERE day IS NOT NULL ORDER BY month"
        ).fetchall()
    ]
