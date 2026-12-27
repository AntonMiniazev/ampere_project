{{ config(materialized='table') }}

select
    order_id,
    sum(quantity) as ordered_quantity,
    sum(quantity * sales_price) as line_sales_amount,
    count(*) as line_count,
    {{ ampere_silver_lineage_columns() }}
from {{ ref('stg_order_product') }}
group by order_id
