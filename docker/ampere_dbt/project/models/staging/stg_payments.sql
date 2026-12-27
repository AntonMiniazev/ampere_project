select
    order_id::integer as order_id,
    amount::decimal(12, 4) as payment_amount,
    method::varchar as payment_method,
    payment_status::varchar as payment_status,
    payment_date::date as payment_date
from {{ source('bronze', 'payments') }}
where {{ ampere_silver_related_order_predicate('order_id') }}
