"""Declare the source tables captured by the Ampere Debezium connector."""

FACT_TABLES = (
    "orders",
    "order_product",
    "order_status_history",
    "payments",
    "delivery_tracking",
)

DIMENSION_TABLES = (
    "products",
    "costing",
    "clients",
    "delivery_resource",
)

TABLES = FACT_TABLES + DIMENSION_TABLES

# GiB per single-partition business topic. Dimensions use the 1 GiB default.
RETENTION_GIB = {
    "orders": 2,
    "order_product": 16,
    "order_status_history": 7,
    "payments": 4,
    "delivery_tracking": 6,
}
