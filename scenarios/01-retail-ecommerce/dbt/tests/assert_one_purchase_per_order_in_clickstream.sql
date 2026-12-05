-- An order is purchased once: two purchase events for one order means
-- deduplication failed.
select order_id, count(*) as purchases
from {{ ref('silver_clickstream_events') }}
where event_type = 'purchase'
group by order_id
having count(*) > 1
