-- Every list-price version seen by extraction, in simulated time.
-- A product's original price has no price_updated_at; later versions carry
-- the simulated moment of the change. Versions changed twice between two
-- extractions are only seen once (documented limitation of watermark
-- extraction; change data capture would catch them).
select
    product_id,
    list_price,
    price_updated_at,
    category,
    category_en,
    min(_extracted_at) as first_extracted_at
from {{ bronze_rds('products') }}
group by product_id, list_price, price_updated_at, category, category_en
