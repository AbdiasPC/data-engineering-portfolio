-- Every purchase on the website must be a real order in the store.
-- Warns instead of failing: an order placed in the last 30 seconds before
-- extraction (the safety lag) can reach the lake a run later than its events.
{{ config(severity = 'warn') }}

select e.event_id, e.order_id
from {{ ref('silver_clickstream_events') }} as e
left join {{ ref('silver_orders') }} as o using (order_id)
where e.event_type = 'purchase'
  and o.order_id is null
