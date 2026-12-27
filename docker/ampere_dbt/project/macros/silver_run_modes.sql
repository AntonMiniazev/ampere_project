{% macro ampere_silver_related_order_predicate(order_expression) -%}
  {%- if env_var('ICEBERG_RUN_MODE', 'full_history') == 'daily_refresh' -%}
    {{ order_expression }} in (select order_id from {{ source('silver_control', 'affected_order_ids') }})
  {%- else -%}
    true
  {%- endif -%}
{%- endmacro %}
