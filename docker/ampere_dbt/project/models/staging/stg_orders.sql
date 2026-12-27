{{ config(materialized='table') }}

select
    id::integer as order_id,
    client_id::integer as client_id,
    order_date::date as order_date,
    order_source_id::integer as order_source_id,
    store_id::integer as store_id,
    order_zone_id::integer as order_zone_id,
    preferred_zone_id_at_order::integer as preferred_zone_id_at_order,
    total_amount::decimal(12, 4) as total_amount,
    delivery_type_id::integer as delivery_type_id
from {{ source('bronze', 'orders') }}
where {{ ampere_silver_related_order_predicate('id') }}
