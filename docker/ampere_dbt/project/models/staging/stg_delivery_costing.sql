select
    cast(zone_id as integer) as zone_id,
    cast(delivery_type_id as integer) as delivery_type_id,
    cast(tariff as decimal(10, 2)) as tariff
from {{ source('bronze', 'delivery_costing') }}
