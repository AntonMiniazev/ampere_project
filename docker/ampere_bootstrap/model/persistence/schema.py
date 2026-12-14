"""Define the PostgreSQL business tables seeded by the v2 bootstrap."""

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    Column,
    Date,
    DateTime,
    ForeignKey,
    Identity,
    Index,
    Integer,
    MetaData,
    Numeric,
    SmallInteger,
    String,
    Table,
)
from sqlalchemy.dialects.postgresql import TIMESTAMP

EVENT_TIME = DateTime().with_variant(TIMESTAMP(precision=2), "postgresql")


def build_schema(schema: str | None) -> MetaData:
    """Define the v2 source tables and their database constraints.

    Args:
        schema: PostgreSQL schema name, or None for unqualified tables.

    Returns:
        SQLAlchemy metadata containing the table definitions.
    """
    metadata = MetaData(schema=schema)

    stores = Table(
        "stores",
        metadata,
        Column("id", SmallInteger, primary_key=True),
        Column("city", String(50), nullable=False),
        Column("store_name", String(50), nullable=False),
    )
    zones = Table(
        "zones",
        metadata,
        Column("id", SmallInteger, primary_key=True),
        Column("store_id", ForeignKey(stores.c.id), nullable=False),
        Column("zone_name", String(50), nullable=False),
    )
    categories = Table(
        "product_categories",
        metadata,
        Column("id", SmallInteger, primary_key=True),
        Column("category_name", String(50), nullable=False),
    )
    products = Table(
        "products",
        metadata,
        Column("id", Integer, primary_key=True),
        Column("product_key", ForeignKey("products.id")),
        Column("product_name", String(255), nullable=False),
        Column("price", Numeric(10, 2), nullable=False),
        Column("unit_type", String(50), nullable=False),
        Column("category_id", ForeignKey(categories.c.id), nullable=False),
        Column("chance", Numeric(4, 2), nullable=False),
        Column("valid_from", Date, nullable=False),
        Column("valid_to", Date),
    )
    Table(
        "assortment",
        metadata,
        Column("product_id", ForeignKey(products.c.id), primary_key=True),
        Column("store_id", ForeignKey(stores.c.id), primary_key=True),
    )
    Table(
        "costing",
        metadata,
        Column("product_id", ForeignKey(products.c.id), primary_key=True),
        Column("store_id", ForeignKey(stores.c.id), primary_key=True),
        Column("valid_from", Date, primary_key=True),
        Column("avg_cost", Numeric(10, 2), nullable=False),
        Column("valid_to", Date),
    )
    delivery_types = Table(
        "delivery_type",
        metadata,
        Column("id", SmallInteger, primary_key=True),
        Column("courier_type", String(50), nullable=False),
    )
    Table(
        "delivery_costing",
        metadata,
        Column("zone_id", ForeignKey(zones.c.id), primary_key=True),
        Column("delivery_type_id", ForeignKey(delivery_types.c.id), primary_key=True),
        Column("tariff", Numeric(4, 2), nullable=False),
    )
    order_statuses = Table(
        "order_statuses",
        metadata,
        Column("id", SmallInteger, primary_key=True),
        Column("order_status", String(50), nullable=False, unique=True),
    )
    clients = Table(
        "clients",
        metadata,
        Column("id", Integer, Identity(), primary_key=True),
        Column("fullname", String(255), nullable=False),
        Column("preferred_store_id", ForeignKey(stores.c.id), nullable=False),
        Column("registration_date", Date, nullable=False),
        Column("updated_at", Date),
        Column("churned", Boolean, nullable=False),
    )
    couriers = Table(
        "delivery_resource",
        metadata,
        Column("id", SmallInteger, primary_key=True),
        Column("fullname", String(50), nullable=False),
        Column("delivery_type_id", ForeignKey(delivery_types.c.id), nullable=False),
        Column("store_id", ForeignKey(stores.c.id), nullable=False),
        Column("created_at", Date, nullable=False),
        Column("updated_at", Date),
        Column("active_flag", Boolean, nullable=False),
    )
    orders = Table(
        "orders",
        metadata,
        Column("id", Integer, Identity(), primary_key=True),
        Column("client_id", ForeignKey(clients.c.id), nullable=False),
        Column("order_date", Date, nullable=False),
        Column("order_source_id", SmallInteger, nullable=False),
        Column("store_id", ForeignKey(stores.c.id), nullable=False),
        Column("order_zone_id", ForeignKey(zones.c.id)),
        Column("preferred_zone_id_at_order", ForeignKey(zones.c.id)),
        Column("delivery_type_id", ForeignKey(delivery_types.c.id), nullable=False),
        Column("total_amount", Numeric(12, 4), nullable=False),
    )
    Table(
        "order_product",
        metadata,
        Column("order_id", ForeignKey(orders.c.id), primary_key=True),
        Column("order_date", Date, nullable=False),
        Column("product_id", ForeignKey(products.c.id), primary_key=True),
        Column("quantity", Numeric(6, 2), nullable=False),
        Column("sales_price", Numeric(10, 2), nullable=False),
    )
    history = Table(
        "order_status_history",
        metadata,
        Column("order_id", ForeignKey(orders.c.id), primary_key=True),
        Column("order_status_id", ForeignKey(order_statuses.c.id), primary_key=True),
        Column("status_datetime", EVENT_TIME, nullable=False),
    )
    Table(
        "payments",
        metadata,
        Column("order_id", ForeignKey(orders.c.id), primary_key=True),
        Column("amount", Numeric(12, 4), nullable=False),
        Column("method", String(50), nullable=False),
        Column("payment_status", String(50), nullable=False),
        Column("payment_date", Date, nullable=False),
        CheckConstraint("payment_status IN ('paid', 'unpaid')", name="ck_payment_status"),
    )
    Table(
        "delivery_tracking",
        metadata,
        Column("order_id", ForeignKey(orders.c.id), primary_key=True),
        Column("courier_id", ForeignKey(couriers.c.id), nullable=False),
        Column("status", String(9), nullable=False),
        Column("assigned_at", EVENT_TIME, nullable=False),
        Column("picked_up_at", EVENT_TIME),
        Column("delivered_at", EVENT_TIME),
        CheckConstraint(
            "(status = 'assigned' AND picked_up_at IS NULL AND delivered_at IS NULL)"
            " OR (status = 'picked_up' AND picked_up_at IS NOT NULL AND picked_up_at >= assigned_at"
            " AND delivered_at IS NULL)"
            " OR (status = 'delivered' AND picked_up_at IS NOT NULL AND delivered_at IS NOT NULL"
            " AND picked_up_at >= assigned_at AND delivered_at >= picked_up_at)",
            name="ck_tracking_timeline",
        ),
    )
    Index("ix_orders_order_date", orders.c.order_date, orders.c.id)
    Index("ix_status_order_datetime", history.c.order_id, history.c.status_datetime.desc())
    return metadata
