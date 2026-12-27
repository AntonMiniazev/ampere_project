select
    cast(id as integer) as zone_id,
    cast(store_id as integer) as store_id,
    cast(zone_name as varchar) as zone_name
from {{ source('bronze', 'zones') }}
