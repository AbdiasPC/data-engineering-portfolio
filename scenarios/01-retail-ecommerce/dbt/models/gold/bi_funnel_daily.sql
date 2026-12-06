-- Daily website funnel by channel and device for BI tools.
select
    full_date,
    channel_group,
    utm_source,
    utm_medium,
    device,
    sessions,
    sessions_with_product_view,
    sessions_with_cart,
    sessions_with_checkout,
    sessions_with_purchase
from {{ ref('agg_funnel_daily') }}
