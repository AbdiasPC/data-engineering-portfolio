-- One row per website visit.
select
    s.session_id,
    {{ date_key('s.started_at') }} as date_key,
    {{ channel_key('s.utm_source', 's.utm_medium') }} as channel_key,
    case when s.customer_unique_id is not null then md5(s.customer_unique_id) end
        as customer_key,
    s.device,
    s.schema_version,
    s.started_at,
    s.ended_at,
    round(epoch(s.ended_at - s.started_at) / 60, 2) as duration_minutes,
    s.events,
    s.product_views,
    s.viewed_product,
    s.added_to_cart,
    s.started_checkout,
    s.purchased,
    s.order_id
from {{ ref('silver_sessions') }} as s
