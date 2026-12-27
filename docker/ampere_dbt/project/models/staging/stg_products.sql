select
    id::integer as product_id,
    coalesce(product_key, id)::integer as product_key,
    product_name::varchar as product_name,
    price::decimal(10, 2) as unit_price,
    unit_type::varchar as unit_type,
    category_id::integer as category_id,
    chance::decimal(8, 2) as selection_weight,
    valid_from::date as valid_from,
    valid_to::date as valid_to
from {{ source('bronze', 'products') }}
