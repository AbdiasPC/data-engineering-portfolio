-- The BI aggregates must add up to the facts they summarize.
with sales as (
    select
        (select round(sum(gmv), 2) from {{ ref('agg_daily_sales') }}) as agg_gmv,
        (select round(sum(gmv), 2) from {{ ref('fact_order_items') }}) as fact_gmv,
        (select round(sum(net_revenue), 2) from {{ ref('agg_daily_sales') }}) as agg_net,
        (select round(sum(net_revenue), 2) from {{ ref('fact_order_items') }}) as fact_net,
        (select sum(items) from {{ ref('agg_daily_sales') }}) as agg_items,
        (select count(*) from {{ ref('fact_order_items') }}) as fact_items,
        (select round(sum(voucher_spend), 2) from {{ ref('agg_daily_sales') }}) as agg_voucher,
        (select round(sum(voucher_amount), 2) from {{ ref('fact_order_items') }}) as fact_voucher
),
funnel as (
    select
        (select sum(sessions) from {{ ref('agg_funnel_daily') }}) as agg_sessions,
        (select count(*) from {{ ref('fact_sessions') }}) as fact_sessions
)
select * from sales, funnel
where agg_gmv <> fact_gmv
   or agg_net <> fact_net
   or agg_items <> fact_items
   or abs(agg_voucher - fact_voucher) > 0.05
   or agg_sessions <> fact_sessions
