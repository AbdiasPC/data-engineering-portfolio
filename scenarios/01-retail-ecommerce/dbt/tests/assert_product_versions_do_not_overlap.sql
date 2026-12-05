-- SCD2: each product has exactly one current version and no overlapping ranges.
with ordered as (
    select
        product_id,
        valid_from,
        valid_to,
        lead(valid_from) over (partition by product_id order by valid_from) as next_from
    from {{ ref('dim_product') }}
),
bad_ranges as (
    select product_id from ordered
    where valid_to <= valid_from or (next_from is not null and valid_to <> next_from)
),
bad_current as (
    select product_id from {{ ref('dim_product') }}
    group by product_id
    having count(*) filter (where is_current) <> 1
)
select * from bad_ranges
union all
select * from bad_current
