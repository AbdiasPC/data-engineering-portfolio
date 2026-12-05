-- Type 2 slowly changing dimension: one row per product and list-price version.
-- valid_from is the simulated time of the price change (1900-01-01 for the
-- original price); valid_to is the next version's valid_from (9999-12-31 for
-- the current one). A sale joins the version valid when it was purchased.
with versions as (
    select
        product_id,
        list_price,
        -- The first version a product ever had is valid from the beginning of time,
        -- so every sale finds a version even if extraction missed its original price.
        case
            when row_number() over (partition by product_id order by price_updated_at nulls first) = 1
                then timestamp '1900-01-01'
            else price_updated_at
        end as valid_from,
        category,
        category_en
    from {{ ref('silver_products_history') }}
),
ranged as (
    select
        *,
        lead(valid_from) over (partition by product_id order by valid_from) as next_from
    from versions
)
select
    md5(product_id || '|' || cast(valid_from as varchar)) as product_key,
    r.product_id,
    coalesce(r.category_en, r.category, 'unknown') as category,
    r.category as category_pt,
    r.list_price,
    r.valid_from,
    coalesce(r.next_from, timestamp '9999-12-31') as valid_to,
    r.next_from is null as is_current,
    p.weight_g,
    p.length_cm,
    p.height_cm,
    p.width_cm
from ranged as r
join {{ ref('silver_products') }} as p using (product_id)
