# Iceberg table inventory

## ampere_raw

| Table | Mode | Partition |
|---|---|---|
| `assortment` | dictionary_snapshot | Unpartitioned |
| `clients` | wal_cdc | Unpartitioned |
| `costing` | wal_cdc | Unpartitioned |
| `delivery_costing` | dictionary_snapshot | Unpartitioned |
| `delivery_resource` | wal_cdc | Unpartitioned |
| `delivery_tracking` | wal_cdc | months(assigned_at) |
| `delivery_type` | dictionary_snapshot | Unpartitioned |
| `order_product` | wal_cdc | months(order_date) |
| `order_status_history` | wal_cdc | months(status_datetime) |
| `order_statuses` | dictionary_snapshot | Unpartitioned |
| `orders` | wal_cdc | months(order_date) |
| `payments` | wal_cdc | months(payment_date) |
| `product_categories` | dictionary_snapshot | Unpartitioned |
| `products` | wal_cdc | Unpartitioned |
| `stores` | dictionary_snapshot | Unpartitioned |
| `zones` | dictionary_snapshot | Unpartitioned |

## ampere_bronze

| Table | Mode | Partition |
|---|---|---|
| `assortment` | current state | Unpartitioned |
| `clients` | current state | Unpartitioned |
| `costing` | current state | Unpartitioned |
| `delivery_costing` | current state | Unpartitioned |
| `delivery_resource` | current state | Unpartitioned |
| `delivery_tracking` | current state | Unpartitioned |
| `delivery_type` | current state | Unpartitioned |
| `order_product` | current state | months(order_date) |
| `order_status_history` | current state | months(status_datetime) |
| `order_statuses` | current state | Unpartitioned |
| `orders` | current state | months(order_date) |
| `payments` | current state | months(payment_date) |
| `product_categories` | current state | Unpartitioned |
| `products` | current state | Unpartitioned |
| `stores` | current state | Unpartitioned |
| `zones` | current state | Unpartitioned |

## ampere_silver

| Table | Mode | Partition |
|---|---|---|
| `budget_orders_sales` | full_snapshot | Unpartitioned |
| `dim_assortment` | full_snapshot | Unpartitioned |
| `dim_client_preference_history` | full_snapshot | Unpartitioned |
| `dim_clients` | full_snapshot | Unpartitioned |
| `dim_costing` | full_snapshot | Unpartitioned |
| `dim_delivery_costing` | full_snapshot | Unpartitioned |
| `dim_delivery_resource` | full_snapshot | Unpartitioned |
| `dim_delivery_type` | full_snapshot | Unpartitioned |
| `dim_order_statuses` | full_snapshot | Unpartitioned |
| `dim_product_categories` | full_snapshot | Unpartitioned |
| `dim_products` | full_snapshot | Unpartitioned |
| `dim_stores` | full_snapshot | Unpartitioned |
| `dim_zones` | full_snapshot | Unpartitioned |
| `fact_delivery_tracking` | partial | Unpartitioned |
| `fact_order_product` | partial | identity(order_date) |
| `fact_order_status_history` | partial | identity(order_date) |
| `fact_orders` | partial | Unpartitioned |
| `fact_payments` | partial | Unpartitioned |

## ampere_gold

| Table | Mode | Partition |
|---|---|---|
| `delivery_courier_performance_monthly_store` | affected_month_snapshot | Unpartitioned |
| `financial_performance_monthly_store` | affected_month_snapshot | Unpartitioned |
| `financial_product_margin_monthly_store` | affected_month_snapshot | Unpartitioned |
| `marketing_active_client_month` | affected_month_snapshot | Unpartitioned |
| `marketing_category_sales_monthly_store` | affected_month_snapshot | Unpartitioned |
| `marketing_client_metrics_monthly_store` | affected_month_snapshot | Unpartitioned |
| `marketing_product_sales_monthly_store` | affected_month_snapshot | Unpartitioned |
| `marketing_sales_budget_monthly_store` | affected_month_snapshot | Unpartitioned |
