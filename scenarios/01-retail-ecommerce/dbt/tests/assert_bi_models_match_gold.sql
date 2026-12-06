-- The BI-shaped tables carry exactly the gold numbers: same orders, same GMV,
-- same sessions, same customers.
select 'orders' as check_name
where (select count(*) from {{ ref('bi_orders') }})
   <> (select count(*) from {{ ref('fact_order_fulfillment') }})
union all
select 'order gmv'
where (select round(sum(order_gmv), 2) from {{ ref('bi_orders') }})
   <> (select round(sum(gmv), 2) from {{ ref('fact_order_items') }})
union all
select 'daily gmv'
where (select round(sum(gmv), 2) from {{ ref('bi_sales_daily') }})
   <> (select round(sum(gmv), 2) from {{ ref('fact_order_items') }})
union all
select 'sessions'
where (select sum(sessions) from {{ ref('bi_funnel_daily') }})
   <> (select count(*) from {{ ref('fact_sessions') }})
union all
select 'customers'
where (select count(*) from {{ ref('bi_customers') }})
   <> (select count(*) from {{ ref('dim_customer') }})
union all
select 'late orders'
where (select sum(late_flag) from {{ ref('bi_orders') }})
   <> (select count(*) from {{ ref('fact_order_fulfillment') }} where is_late)
