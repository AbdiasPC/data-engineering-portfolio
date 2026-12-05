-- Daily funnel by channel and device, pre-aggregated for the BI layer.
-- Conversion rates are computed in the dashboard from these counts.
select
    f.date_key,
    d.full_date,
    ch.channel_group,
    ch.utm_source,
    ch.utm_medium,
    f.device,
    count(*) as sessions,
    count(*) filter (where f.viewed_product) as sessions_with_product_view,
    count(*) filter (where f.added_to_cart) as sessions_with_cart,
    count(*) filter (where f.started_checkout) as sessions_with_checkout,
    count(*) filter (where f.purchased) as sessions_with_purchase
from {{ ref('fact_sessions') }} as f
join {{ ref('dim_date') }} as d using (date_key)
join {{ ref('dim_channel') }} as ch using (channel_key)
group by all
