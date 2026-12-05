-- A review is identified by (review_id, order_id): review_id alone repeats in Olist.
select
    review_id,
    order_id,
    score,
    created_at,
    answered_at,
    deleted_at is not null as is_deleted,
    updated_at as source_updated_at,
    _extracted_at as extracted_at
from {{ bronze_rds('reviews') }}
{{ latest_version('review_id, order_id') }}
