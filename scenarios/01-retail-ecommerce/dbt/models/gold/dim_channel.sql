-- Marketing channels seen on the website, grouped for reporting.
with seen as (
    select distinct
        coalesce(utm_source, 'unknown') as utm_source,
        coalesce(utm_medium, 'unknown') as utm_medium
    from {{ ref('silver_sessions') }}
)
select
    {{ channel_key('s.utm_source', 's.utm_medium') }} as channel_key,
    s.utm_source,
    s.utm_medium,
    coalesce(m.channel_group, 'Other') as channel_group,
    coalesce(m.is_paid, false) as is_paid
from seen as s
left join {{ ref('channel_mapping') }} as m using (utm_source, utm_medium)
