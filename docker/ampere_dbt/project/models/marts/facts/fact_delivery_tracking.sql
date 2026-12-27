select
    dt.order_id,
    fo.order_date,
    fo.client_id,
    fo.store_id,
    dt.courier_id,
    dr.delivery_resource_name,
    dr.courier_type,
    dt.status,
    dt.assigned_at,
    dt.picked_up_at,
    dt.delivered_at,
    {{ ampere_silver_lineage_columns() }}
from {{ ref('stg_delivery_tracking') }} as dt
join {{ ref('fact_orders') }} as fo
    on dt.order_id = fo.order_id
left join {{ ref('dim_delivery_resource') }} as dr
    on dt.courier_id = dr.delivery_resource_id
