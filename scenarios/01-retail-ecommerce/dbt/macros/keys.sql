{# Surrogate keys shared by dimensions and facts, so both sides hash the same way. #}
{% macro channel_key(source, medium) -%}
    md5(coalesce({{ source }}, 'unknown') || '|' || coalesce({{ medium }}, 'unknown'))
{%- endmacro %}

{% macro date_key(ts) -%}
    cast(strftime({{ ts }}, '%Y%m%d') as integer)
{%- endmacro %}

{# Great-circle distance in km between two points given in degrees. #}
{% macro distance_km(lat1, lng1, lat2, lng2) -%}
    round(2 * 6371 * asin(sqrt(
        pow(sin(radians({{ lat2 }} - {{ lat1 }}) / 2), 2)
        + cos(radians({{ lat1 }})) * cos(radians({{ lat2 }}))
          * pow(sin(radians({{ lng2 }} - {{ lng1 }}) / 2), 2)
    )), 1)
{%- endmacro %}
