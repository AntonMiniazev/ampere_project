{{ config(tags=['silver']) }}
select client_id
from {{ ref('dim_clients') }}
where registration_date is null
   or (is_churned and (updated_at is null or updated_at < registration_date))
