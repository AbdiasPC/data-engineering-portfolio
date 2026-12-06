-- One row per order, shaped for BI tools (Superset now, QuickSight later):
-- descriptive columns joined in, and yes/no facts as 0/1 numbers, because
-- QuickSight has no boolean type. Every rate is then sum(flag) / sum(base flag)
-- in either tool, with no business logic left to re-implement.
select
    f.order_id,
    f.purchased_at,
    cast(f.purchased_at as date) as purchase_date,
    f.status,
    c.region as customer_region,
    c.state as customer_state,
    coalesce(ch.channel_group, 'Unattributed') as channel_group,
    f.main_payment_type,
    f.items,
    f.order_gmv,
    f.order_net_revenue,
    f.order_freight,
    f.amount_paid,
    f.voucher_amount,
    f.review_score,
    f.days_to_deliver,
    f.days_vs_estimate,
    f.promised_days,
    f.seller_handling_days,
    f.carrier_transit_days,
    f.max_distance_km,
    case
        when f.max_distance_km is null then 'Unknown'
        when f.max_distance_km < 100 then '1. Under 100 km'
        when f.max_distance_km < 500 then '2. 100-500 km'
        when f.max_distance_km < 1000 then '3. 500-1,000 km'
        when f.max_distance_km < 2000 then '4. 1,000-2,000 km'
        else '5. Over 2,000 km'
    end as distance_band,
    case
        when f.late_cause is not null then 'Late: ' || f.late_cause
        when f.is_delivered then 'On time'
        else 'Not delivered'
    end as delivery_outcome,
    -- the customer's previous order, to tell compensation vouchers from campaigns
    case
        when f.customer_order_number = 1 then '1. First order'
        when f.previous_order_was_late then '2. After a late order'
        when f.previous_order_review_score <= 2 then '3. After a 1-2 star order'
        else '4. After a good order'
    end as previous_experience,
    -- 0/1 flags
    1 as order_flag,
    cast(f.is_canceled as integer) as canceled_flag,
    cast(f.is_delivered as integer) as delivered_flag,
    cast(coalesce(f.is_late, false) as integer) as late_flag,
    cast(f.late_cause = 'seller' as integer) as seller_late_flag,
    cast(f.late_cause = 'carrier' as integer) as carrier_late_flag,
    cast(f.is_voucher_order as integer) as voucher_flag,
    cast(f.is_installment_purchase as integer) as installment_flag,
    cast(f.review_score is not null as integer) as reviewed_flag,
    coalesce(f.review_score, 0) as review_score_or_zero
from {{ ref('fact_order_fulfillment') }} as f
join {{ ref('dim_customer') }} as c using (customer_key)
left join {{ ref('dim_channel') }} as ch using (channel_key)
