select
    cast(id as integer) as delivery_resource_id,
    cast(fullname as varchar) as delivery_resource_name,
    cast(delivery_type_id as integer) as delivery_type_id,
    cast(store_id as integer) as store_id,
    cast(created_at as date) as created_at,
    cast(updated_at as date) as updated_at,
    cast(active_flag as boolean) as is_active
from {{ source('bronze', 'delivery_resource') }}
