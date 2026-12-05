-- One row per event: delivery duplicates (same event_id) removed, keeping the
-- first arrival. Late events keep their original time and are flagged.
with delivered as (
    select
        *,
        count(*) over (partition by event_id) as copies_delivered
    from {{ bronze_clickstream() }}
)
select
    event_id,
    event_type,
    event_ts,
    cast(event_ts as date) as event_date,
    session_id,
    anonymous_id,
    customer_unique_id,
    product_id,
    order_id,
    page,
    device,
    utm_source,
    utm_medium,
    schema_version,
    app_version,
    _arrival_dt as arrival_date,
    cast(event_ts as date) < _arrival_dt as is_late,
    copies_delivered
from delivered
qualify row_number() over (partition by event_id order by _arrival_dt, _source_file) = 1
