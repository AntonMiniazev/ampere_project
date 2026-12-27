{{ config(tags=['mutable_dimension']) }}

with client_transitions as (
    select
        client_id,
        preferred_store_id,
        registration_date,
        registration_date as updated_at,
        false as is_churned,
        registration_date as effective_from,
        1::integer as transition_order
    from {{ ref('dim_clients') }}

    union all

    select
        client_id,
        preferred_store_id,
        registration_date,
        updated_at,
        true as is_churned,
        updated_at as effective_from,
        2::integer as transition_order
    from {{ ref('dim_clients') }}
    where is_churned
)
select
    *,
    {{ ampere_silver_lineage_columns() }}
from client_transitions
