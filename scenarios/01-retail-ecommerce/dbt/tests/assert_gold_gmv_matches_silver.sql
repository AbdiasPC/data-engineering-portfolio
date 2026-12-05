-- Revenue must reconcile to the cent: every silver item lands in the fact once.
with silver as (
    select count(*) as items, round(sum(price), 2) as gmv
    from {{ ref('silver_order_items') }}
),
gold as (
    select count(*) as items, round(sum(gmv), 2) as gmv
    from {{ ref('fact_order_items') }}
)
select * from silver, gold
where silver.items <> gold.items or silver.gmv <> gold.gmv
