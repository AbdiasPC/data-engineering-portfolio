-- One map point per zip-code prefix (reference data).
select
    zip_prefix,
    lat,
    lng,
    deleted_at is not null as is_deleted,
    updated_at as source_updated_at,
    _extracted_at as extracted_at
from {{ bronze_rds('zip_codes') }}
{{ latest_version('zip_prefix') }}
