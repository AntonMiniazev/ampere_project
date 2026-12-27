{{ config(materialized='table') }}

select
    osh.order_id,
    osh.order_status_id as latest_order_status_id,
    os.order_status as latest_order_status,
    osh.status_datetime as latest_status_datetime
from {{ ref('stg_order_status_history') }} as osh
left join {{ ref('stg_order_statuses') }} as os
    on osh.order_status_id = os.order_status_id
qualify row_number() over (
    partition by osh.order_id
    order by osh.status_datetime desc, osh.order_status_id desc
) = 1
