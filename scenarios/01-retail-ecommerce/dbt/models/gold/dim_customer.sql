-- One row per real person (customer_unique_id). In Olist customer_id is
-- generated per order, so counting customer_id would make every buyer new.
with orders as (
    select
        c.customer_unique_id,
        c.zip_prefix,
        c.city,
        c.state,
        o.purchased_at
    from {{ ref('silver_orders') }} as o
    join {{ ref('silver_customers') }} as c using (customer_id)
    where not o.is_deleted  -- same orders as the facts
),
latest as (
    select *
    from orders
    qualify row_number() over (partition by customer_unique_id order by purchased_at desc) = 1
),
summary as (
    select
        customer_unique_id,
        min(purchased_at) as first_order_at,
        max(purchased_at) as last_order_at,
        count(*) as orders
    from orders
    group by customer_unique_id
)
select
    md5(customer_unique_id) as customer_key,
    s.customer_unique_id,
    l.zip_prefix,
    l.city,
    l.state,
    coalesce(r.region, 'Unknown') as region,
    z.lat,
    z.lng,
    cast(s.first_order_at as date) as first_order_date,
    cast(s.last_order_at as date) as last_order_date,
    s.orders,
    s.orders > 1 as is_repeat_customer
from summary as s
join latest as l using (customer_unique_id)
left join {{ ref('state_region') }} as r on r.state = l.state
left join {{ ref('silver_zip_codes') }} as z on z.zip_prefix = l.zip_prefix
