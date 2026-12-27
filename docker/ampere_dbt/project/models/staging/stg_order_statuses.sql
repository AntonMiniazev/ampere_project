select
    cast(id as integer) as order_status_id,
    cast(order_status as varchar) as order_status
from {{ source('bronze', 'order_statuses') }}
