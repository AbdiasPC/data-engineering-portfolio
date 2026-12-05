-- One row per order: an accumulating snapshot of its milestones, rebuilt as
-- orders move from created to delivered. Durations are in days.
with items as (
    select
        order_id,
        count(*) as items,
        sum(price) as order_gmv,
        sum(price + freight_value) as order_value_with_freight
    from {{ ref('silver_order_items') }}
    group by order_id
),
payments as (
    select
        order_id,
        arg_max(payment_type, amount) as main_payment_type,
        max(installments) as installments,
        sum(amount) as amount_paid,
        coalesce(sum(amount) filter (where payment_type = 'voucher'), 0) as voucher_amount,
        count(*) filter (where payment_type = 'voucher') as voucher_payments
    from {{ ref('silver_payments') }}
    group by order_id
),
reviews as (
    select order_id, avg(score) as review_score
    from {{ ref('silver_reviews') }}
    group by order_id
),
purchase_session as (
    select order_id, utm_source, utm_medium
    from {{ ref('silver_sessions') }}
    where purchased
),
base as (
    select
        o.order_id,
        md5(c.customer_unique_id) as customer_key,
        {{ date_key('o.purchased_at') }} as purchase_date_key,
        case when s.order_id is not null then {{ channel_key('s.utm_source', 's.utm_medium') }} end
            as channel_key,
        o.status,
        o.status in ('canceled', 'unavailable') as is_canceled,
        o.delivered_at is not null as is_delivered,
        o.purchased_at,
        o.approved_at,
        o.shipped_at,
        o.delivered_at,
        o.estimated_delivery_at,
        round(greatest(epoch(o.approved_at - o.purchased_at), 0) / 86400, 2) as days_to_approve,
        round(greatest(epoch(o.shipped_at - o.purchased_at), 0) / 86400, 2) as days_to_ship,
        round(greatest(epoch(o.delivered_at - o.purchased_at), 0) / 86400, 2) as days_to_deliver,
        case when o.delivered_at is not null
            then o.delivered_at > o.estimated_delivery_at end as is_late,
        case when o.delivered_at is not null
            then round(epoch(o.delivered_at - o.estimated_delivery_at) / 86400, 2) end
            as days_late,
        r.review_score,
        coalesce(i.items, 0) as items,
        coalesce(i.order_gmv, 0) as order_gmv,
        case when o.status in ('canceled', 'unavailable') then 0
            else coalesce(i.order_value_with_freight, 0) end as order_net_revenue,
        p.main_payment_type,
        p.installments,
        p.amount_paid,
        coalesce(p.voucher_amount, 0) as voucher_amount,
        coalesce(p.voucher_payments, 0) as voucher_payments,
        coalesce(p.voucher_amount, 0) > 0 as is_voucher_order,
        case when p.amount_paid > 0 then round(coalesce(p.voucher_amount, 0) / p.amount_paid, 4) end
            as voucher_share_of_payment
    from {{ ref('silver_orders') }} as o
    join {{ ref('silver_customers') }} as c using (customer_id)
    left join items as i using (order_id)
    left join payments as p using (order_id)
    left join reviews as r using (order_id)
    left join purchase_session as s using (order_id)
),
with_history as (
    -- The customer's previous order, to see whether vouchers follow a bad experience
    -- (compensation) rather than a campaign.
    select
        *,
        row_number() over customer_orders as customer_order_number,
        lag(is_late) over customer_orders as previous_order_was_late,
        lag(review_score) over customer_orders as previous_order_review_score
    from base
    window customer_orders as (partition by customer_key order by purchased_at, order_id)
)
select * from with_history
