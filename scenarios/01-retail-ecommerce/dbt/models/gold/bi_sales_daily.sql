-- Daily sales by category and region for BI tools: the gold aggregate, as is.
-- Its "orders" column counts orders within each row, so summing it across
-- categories counts an order with items in two categories twice. Order counts
-- and average order value come from bi_orders instead.
select
    full_date,
    category,
    customer_region,
    seller_region,
    items,
    gmv,
    net_revenue,
    freight,
    voucher_spend,
    canceled_items
from {{ ref('agg_daily_sales') }}
