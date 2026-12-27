select
    order_id::integer as order_id,
    order_status_id::integer as order_status_id,
    status_datetime::timestamp as status_datetime
from {{ source('bronze', 'order_status_history') }}
where {{ ampere_silver_related_order_predicate('order_id') }}
