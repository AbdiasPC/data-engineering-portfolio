-- Voucher spend reconciles with the voucher payments in silver, at order level
-- and, for orders with items, after spreading it over the items.
with payments as (
    select round(sum(p.amount), 2) as total
    from {{ ref('silver_payments') }} as p
    join {{ ref('silver_orders') }} as o using (order_id)
    where p.payment_type = 'voucher' and not p.is_deleted and not o.is_deleted
),
orders as (
    select round(sum(voucher_amount), 2) as total from {{ ref('fact_order_fulfillment') }}
),
allocation_gaps as (
    select f.order_id
    from {{ ref('fact_order_fulfillment') }} as f
    join (
        select order_id, sum(voucher_amount) as allocated
        from {{ ref('fact_order_items') }}
        group by order_id
    ) as i using (order_id)
    where abs(f.voucher_amount - i.allocated) > 0.01
)
select 'order total' as check_name, null as order_id
from payments, orders
where payments.total <> orders.total
union all
select 'item allocation', order_id from allocation_gaps
