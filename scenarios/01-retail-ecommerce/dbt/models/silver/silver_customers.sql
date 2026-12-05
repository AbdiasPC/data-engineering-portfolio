-- One row per customer_id (per order in Olist), latest version.
select
    customer_id,
    customer_unique_id,
    zip_prefix,
    city,
    state,
    deleted_at is not null as is_deleted,
    updated_at as source_updated_at,
    _extracted_at as extracted_at
from {{ bronze_rds('customers') }}
{{ latest_version('customer_id') }}
