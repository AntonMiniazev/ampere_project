select
    cast(product_id as integer) as product_id,
    cast(store_id as integer) as store_id
from {{ source('bronze', 'assortment') }}
