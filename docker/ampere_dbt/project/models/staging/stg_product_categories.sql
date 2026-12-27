select
    cast(id as integer) as category_id,
    cast(category_name as varchar) as category_name
from {{ source('bronze', 'product_categories') }}
