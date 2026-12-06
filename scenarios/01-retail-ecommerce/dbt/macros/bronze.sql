{#
  Reading bronze. Only runs that finished are read: a store extraction run
  counts once its _manifest.json exists, and a clickstream day only through
  the files its manifest lists. Files left by a crashed run are ignored.
#}

{% macro bronze_rds(table) -%}
(
    select data.*
    from read_parquet(
        '{{ var("lake_path") }}/bronze/rds/{{ table }}/*/*/*.parquet',
        union_by_name = true
    ) as data
    where data._run_id in (
        select run_id
        from read_json_auto('{{ var("lake_path") }}/bronze/rds/{{ table }}/*/*/_manifest.json')
    )
)
{%- endmacro %}

{#
  The clickstream can legitimately be empty: a fresh lake, or days with no web
  traffic (an outage, a quiet test fixture). Then an empty table with the
  bronze schema is returned instead of failing on "no files found".
#}
{% macro bronze_clickstream() -%}
{%- set manifests = var("lake_path") ~ "/bronze/clickstream/*/_manifest.json" -%}
{%- set has_days = true -%}
{%- if execute -%}
    {%- set found = run_query("select count(*) from glob('" ~ manifests ~ "')") -%}
    {%- set has_days = found.columns[0].values()[0] > 0 -%}
{%- endif -%}
{%- if has_days %}
(
    select data.* exclude (filename)
    from read_parquet(
        '{{ var("lake_path") }}/bronze/clickstream/*/*.parquet',
        union_by_name = true,
        filename = true
    ) as data
    where regexp_extract(data.filename, '[^/]+$') in (
        select unnest(files)
        from read_json_auto('{{ manifests }}')
    )
)
{%- else %}
(
    select
        null::varchar as event_id, null::varchar as event_type, null::timestamp as event_ts,
        null::varchar as session_id, null::varchar as anonymous_id,
        null::varchar as customer_unique_id, null::varchar as product_id,
        null::varchar as order_id, null::varchar as page, null::varchar as device,
        null::varchar as utm_source, null::varchar as utm_medium,
        null::bigint as schema_version, null::varchar as app_version,
        null::varchar as _source_file, null::date as _arrival_dt,
        null::varchar as _run_id, null::timestamptz as _compacted_at
    where false
)
{%- endif %}
{%- endmacro %}

{# Keep the latest version of each row: newest source change, then newest extraction. #}
{% macro latest_version(key) -%}
    qualify row_number() over (
        partition by {{ key }}
        order by updated_at desc, _extracted_at desc
    ) = 1
{%- endmacro %}
