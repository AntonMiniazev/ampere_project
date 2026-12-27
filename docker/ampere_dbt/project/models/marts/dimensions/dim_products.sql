{{ config(tags=['mutable_dimension']) }}

select
    p.product_id,
    p.product_key,
    p.product_name,
    p.unit_price,
    p.unit_type,
    p.category_id,
    c.category_name,
    p.selection_weight,
    p.valid_from,
    p.valid_to,
    {{ ampere_silver_lineage_columns() }}
from {{ ref('stg_products') }} as p
left join {{ ref('dim_product_categories') }} as c
    on p.category_id = c.category_id
