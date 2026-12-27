{{ config(tags=['snapshot_dimension']) }}

select
    concat_ws('|', cast(a.store_id as varchar), cast(a.product_id as varchar)) as assortment_key,
    a.store_id,
    s.store_name,
    a.product_id,
    p.product_name,
    p.category_id,
    p.category_name,
    {{ ampere_silver_lineage_columns() }}
from {{ ref('stg_assortment') }} as a
left join {{ ref('dim_stores') }} as s
    on a.store_id = s.store_id
left join {{ ref('dim_products') }} as p
    on a.product_id = p.product_id
