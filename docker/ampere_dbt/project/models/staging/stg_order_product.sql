select
    order_id::integer as order_id,
    order_date::date as order_date,
    product_id::integer as product_id,
    quantity::decimal(10, 2) as quantity,
    sales_price::decimal(10, 2) as sales_price
from {{ source('bronze', 'order_product') }}
where {{ ampere_silver_related_order_predicate('order_id') }}
