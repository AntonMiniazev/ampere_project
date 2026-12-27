select
    cast(id as integer) as delivery_type_id,
    cast(courier_type as varchar) as courier_type
from {{ source('bronze', 'delivery_type') }}
