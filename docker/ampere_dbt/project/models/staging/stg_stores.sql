select
    cast(id as integer) as store_id,
    cast(city as varchar) as city,
    cast(store_name as varchar) as store_name
from {{ source('bronze', 'stores') }}
