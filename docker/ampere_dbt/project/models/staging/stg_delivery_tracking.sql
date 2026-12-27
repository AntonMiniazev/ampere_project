select
    order_id::integer as order_id,
    courier_id::integer as courier_id,
    status::varchar as status,
    assigned_at::timestamp as assigned_at,
    picked_up_at::timestamp as picked_up_at,
    delivered_at::timestamp as delivered_at
from {{ source('bronze', 'delivery_tracking') }}
where {{ ampere_silver_related_order_predicate('order_id') }}
