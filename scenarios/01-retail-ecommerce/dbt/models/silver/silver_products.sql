-- Current state of each product, including its current list price.
select
    product_id,
    category,
    category_en,
    list_price,
    price_updated_at,
    weight_g,
    length_cm,
    height_cm,
    width_cm,
    deleted_at is not null as is_deleted,
    updated_at as source_updated_at,
    _extracted_at as extracted_at
from {{ bronze_rds('products') }}
{{ latest_version('product_id') }}
