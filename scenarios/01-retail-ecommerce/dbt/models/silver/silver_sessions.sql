-- One row per website visit, with its funnel steps.
select
    session_id,
    any_value(anonymous_id) as anonymous_id,
    max(customer_unique_id) as customer_unique_id,
    min(event_ts) as started_at,
    max(event_ts) as ended_at,
    cast(min(event_ts) as date) as session_date,
    any_value(utm_source) as utm_source,
    any_value(utm_medium) as utm_medium,
    any_value(device) as device,
    max(schema_version) as schema_version,
    count(*) as events,
    count(*) filter (where event_type = 'product_view') as product_views,
    bool_or(event_type = 'product_view') as viewed_product,
    bool_or(event_type = 'add_to_cart') as added_to_cart,
    bool_or(event_type = 'checkout_start') as started_checkout,
    bool_or(event_type = 'purchase') as purchased,
    max(order_id) as order_id
from {{ ref('silver_clickstream_events') }}
group by session_id
