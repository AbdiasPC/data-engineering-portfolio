-- Append-only in the store; bronze can hold a row more than once (overlap, reruns).
select
    id as status_event_id,
    order_id,
    status,
    changed_at
from {{ bronze_rds('order_status_history') }}
qualify row_number() over (partition by id order by _extracted_at) = 1
