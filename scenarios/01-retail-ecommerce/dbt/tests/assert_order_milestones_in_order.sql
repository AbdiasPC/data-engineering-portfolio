{{ config(severity='warn') }}
-- Raw Olist has some milestones out of order (delivered before shipped, for
-- example). We keep them as they are and surface the count as a warning.
select order_id
from {{ ref('fact_order_fulfillment') }}
where approved_at < purchased_at
   or shipped_at < purchased_at
   or delivered_at < shipped_at
