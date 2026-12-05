-- Every late delivery has a cause, and only late deliveries have one.
select order_id
from {{ ref('fact_order_fulfillment') }}
where (late_cause is not null) <> coalesce(is_late, false)
