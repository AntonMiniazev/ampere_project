{% macro ampere_is_delivered(status_column) -%}
    lower(trim({{ status_column }})) = 'delivered'
{%- endmacro %}
