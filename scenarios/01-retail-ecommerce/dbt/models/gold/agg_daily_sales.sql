-- Daily sales by category and region, pre-aggregated for the BI layer.
-- No stored ratios: average order value and the like are computed in BI.
-- Sums (items, GMV, revenue, freight, voucher spend) add up across rows.
-- orders and voucher_orders are distinct counts per row: an order with items in
-- two categories or from two sellers counts in both rows, so summing them across
-- rows overcounts. Count orders from fact_order_fulfillment or bi_orders.
select
    f.date_key,
    d.full_date,
    p.category,
    c.region as customer_region,
    s.region as seller_region,
    count(distinct f.order_id) as orders,
    count(*) as items,
    sum(f.gmv) as gmv,
    sum(f.net_revenue) as net_revenue,
    sum(f.freight_value) as freight,
    round(sum(f.voucher_amount), 2) as voucher_spend,
    count(distinct f.order_id) filter (where f.voucher_amount > 0) as voucher_orders,
    count(*) filter (where f.is_canceled) as canceled_items
from {{ ref('fact_order_items') }} as f
join {{ ref('dim_date') }} as d using (date_key)
join {{ ref('dim_product') }} as p using (product_key)
join {{ ref('dim_customer') }} as c using (customer_key)
join {{ ref('dim_seller') }} as s using (seller_key)
group by all
