{{ config(alias='marketing_active_client_month', tags=['gold', 'publish']) }}

select distinct
    cast(date_trunc('month', order_date) as date) as month,
    store_id,
    client_id
from {{ source('silver', 'fact_orders') }}
where {{ ampere_is_delivered('latest_order_status') }}
  and order_date is not null
  and client_id is not null
  and {{ ampere_gold_month_predicate("date_trunc('month', order_date)") }}
