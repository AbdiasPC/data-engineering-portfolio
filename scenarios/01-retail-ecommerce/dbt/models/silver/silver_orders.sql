-- One row per order, at its latest known status.
select
    order_id,
    customer_id,
    status,
    purchased_at,
    approved_at,
    shipped_at,
    delivered_at,
    estimated_delivery_at,
    deleted_at is not null as is_deleted,
    updated_at as source_updated_at,
    _extracted_at as extracted_at
from {{ bronze_rds('orders') }}
{{ latest_version('order_id') }}
