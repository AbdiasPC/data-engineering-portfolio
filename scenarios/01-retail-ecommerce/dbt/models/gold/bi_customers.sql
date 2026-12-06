-- One row per customer (person) for BI tools, with 0/1 flags.
select
    customer_key,
    region,
    state,
    first_order_date,
    strftime(first_order_date, '%Y-%m') as first_order_month,
    orders,
    1 as customer_flag,
    cast(is_repeat_customer as integer) as repeat_flag
from {{ ref('dim_customer') }}
