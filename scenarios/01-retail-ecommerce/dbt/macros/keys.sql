{# Surrogate keys shared by dimensions and facts, so both sides hash the same way. #}
{% macro channel_key(source, medium) -%}
    md5(coalesce({{ source }}, 'unknown') || '|' || coalesce({{ medium }}, 'unknown'))
{%- endmacro %}

{% macro date_key(ts) -%}
    cast(strftime({{ ts }}, '%Y%m%d') as integer)
{%- endmacro %}
