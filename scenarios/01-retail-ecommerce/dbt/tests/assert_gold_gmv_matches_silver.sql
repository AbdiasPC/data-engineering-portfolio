-- Revenue must reconcile to the cent: every live silver item lands in the fact
-- once (soft-deleted items and orders are left out).
with silver as (
    select count(*) as items, round(sum(i.price), 2) as gmv
    from {{ ref('silver_order_items') }} as i
    join {{ ref('silver_orders') }} as o using (order_id)
    where not i.is_deleted and not o.is_deleted
),
gold as (
    select count(*) as items, round(sum(gmv), 2) as gmv
    from {{ ref('fact_order_items') }}
)
select * from silver, gold
where silver.items <> gold.items or silver.gmv <> gold.gmv
