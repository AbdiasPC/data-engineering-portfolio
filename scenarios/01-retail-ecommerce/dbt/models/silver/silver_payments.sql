select
    order_id,
    payment_seq,
    payment_type,
    installments,
    amount,
    deleted_at is not null as is_deleted,
    updated_at as source_updated_at,
    _extracted_at as extracted_at
from {{ bronze_rds('payments') }}
{{ latest_version('order_id, payment_seq') }}
