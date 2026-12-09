-- A duration exists exactly when its milestone was reached. Guards against
-- DuckDB's greatest(null, 0) = 0 turning "not delivered yet" into "0 days",
-- which pulled the average delivery time down.
select order_id
from {{ ref('fact_order_fulfillment') }}
where (days_to_approve is null) <> (approved_at is null)
   or (days_to_ship is null) <> (shipped_at is null)
   or (days_to_deliver is null) <> (delivered_at is null)
