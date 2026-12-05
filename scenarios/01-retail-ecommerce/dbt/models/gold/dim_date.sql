-- One row per calendar day covering every order and session, plus a month either side.
with bounds as (
    select
        date_trunc('month', least(
            (select min(cast(purchased_at as date)) from {{ ref('silver_orders') }}),
            coalesce((select min(session_date) from {{ ref('silver_sessions') }}), current_date)
        )) - interval 1 month as first_day,
        date_trunc('month', greatest(
            (select max(cast(purchased_at as date)) from {{ ref('silver_orders') }}),
            coalesce((select max(session_date) from {{ ref('silver_sessions') }}), date '1900-01-01')
        )) + interval 2 month - interval 1 day as last_day
),
days as (
    select cast(unnest(generate_series(first_day, last_day, interval 1 day)) as date) as full_date
    from bounds
)
select
    {{ date_key('full_date') }} as date_key,
    full_date,
    year(full_date) as year,
    quarter(full_date) as quarter,
    month(full_date) as month,
    monthname(full_date) as month_name,
    strftime(full_date, '%Y-%m') as year_month,
    weekofyear(full_date) as iso_week,
    isodow(full_date) as day_of_week,
    dayname(full_date) as day_name,
    isodow(full_date) in (6, 7) as is_weekend
from days
