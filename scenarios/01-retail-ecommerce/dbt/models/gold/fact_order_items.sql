-- One row per item sold. Revenue definitions (also in the README):
--   gmv          = item price, for every order placed, before cancellations,
--                  without freight: demand.
--   net_revenue  = item price + freight, only for orders that weren't
--                  canceled or unavailable: what the business keeps.
-- The product version is the one valid at purchase time (point in time).
with items as (
    select
        i.order_id,
        i.order_item_id,
        i.product_id,
        i.seller_id,
        i.price,
        i.freight_value,
        o.purchased_at,
        o.status,
        o.status in ('canceled', 'unavailable') as is_canceled,
        c.customer_unique_id
    from {{ ref('silver_order_items') }} as i
    join {{ ref('silver_orders') }} as o using (order_id)
    join {{ ref('silver_customers') }} as c using (customer_id)
)
select
    i.order_id,
    i.order_item_id,
    {{ date_key('i.purchased_at') }} as date_key,
    md5(i.customer_unique_id) as customer_key,
    p.product_key,
    md5(i.seller_id) as seller_key,
    i.purchased_at,
    i.status as order_status,
    i.is_canceled,
    i.price as item_price,
    i.freight_value,
    p.list_price as list_price_at_purchase,
    i.price as gmv,
    case when i.is_canceled then 0 else i.price + i.freight_value end as net_revenue
from items as i
left join {{ ref('dim_product') }} as p
    on p.product_id = i.product_id
    and i.purchased_at >= p.valid_from
    and i.purchased_at < p.valid_to
