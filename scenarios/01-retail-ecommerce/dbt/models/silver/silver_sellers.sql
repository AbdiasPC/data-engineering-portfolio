select
    seller_id,
    zip_prefix,
    city,
    state,
    deleted_at is not null as is_deleted,
    updated_at as source_updated_at,
    _extracted_at as extracted_at
from {{ bronze_rds('sellers') }}
{{ latest_version('seller_id') }}
