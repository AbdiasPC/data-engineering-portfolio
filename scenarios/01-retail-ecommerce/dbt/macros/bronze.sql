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

{% macro bronze_clickstream() -%}
(
    select data.* exclude (filename)
    from read_parquet(
        '{{ var("lake_path") }}/bronze/clickstream/*/*.parquet',
        union_by_name = true,
        filename = true
    ) as data
    where regexp_extract(data.filename, '[^/]+$') in (
        select unnest(files)
        from read_json_auto('{{ var("lake_path") }}/bronze/clickstream/*/_manifest.json')
    )
)
{%- endmacro %}

{# Keep the latest version of each row: newest source change, then newest extraction. #}
{% macro latest_version(key) -%}
    qualify row_number() over (
        partition by {{ key }}
        order by updated_at desc, _extracted_at desc
    ) = 1
{%- endmacro %}
