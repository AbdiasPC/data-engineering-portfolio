-- One row per item sold. Revenue definitions (also in the README):
--   gmv          = item price, for every order placed, before cancellations,
--                  without freight: demand.
--   net_revenue  = item price + freight, only for orders that weren't
--                  canceled or unavailable: what the business keeps.
-- The product version is the one valid at purchase time (point in time).
-- distance_km is seller to customer, between zip-code centers (empty when
-- either zip code has no location).
-- voucher_amount spreads the order's voucher payments over its items in
-- proportion to item price + freight, so voucher spend can be cut by category
-- and seller. Allocations sum back to the order's voucher amount (to rounding).
-- Soft-deleted items, orders and payments are left out.
with vouchers as (
    select order_id, sum(amount) as voucher_amount
    from {{ ref('silver_payments') }}
    where payment_type = 'voucher' and not is_deleted
    group by order_id
),
items as (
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
        c.customer_unique_id,
        {{ distance_km('cz.lat', 'cz.lng', 'sz.lat', 'sz.lng') }} as distance_km,
        coalesce(v.voucher_amount, 0) as order_voucher_amount,
        sum(i.price + i.freight_value) over (partition by i.order_id) as order_value
    from {{ ref('silver_order_items') }} as i
    join {{ ref('silver_orders') }} as o using (order_id)
    join {{ ref('silver_customers') }} as c using (customer_id)
    left join vouchers as v on v.order_id = i.order_id
    left join {{ ref('silver_sellers') }} as se on se.seller_id = i.seller_id
    left join {{ ref('silver_zip_codes') }} as cz on cz.zip_prefix = c.zip_prefix
    left join {{ ref('silver_zip_codes') }} as sz on sz.zip_prefix = se.zip_prefix
    where not i.is_deleted and not o.is_deleted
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
    i.distance_km,
    i.price as gmv,
    case when i.is_canceled then 0 else i.price + i.freight_value end as net_revenue,
    case when i.order_value > 0
        then round(i.order_voucher_amount * (i.price + i.freight_value) / i.order_value, 4)
        else 0 end as voucher_amount
from items as i
left join {{ ref('dim_product') }} as p
    on p.product_id = i.product_id
    and i.purchased_at >= p.valid_from
    and i.purchased_at < p.valid_to
