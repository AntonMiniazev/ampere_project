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
