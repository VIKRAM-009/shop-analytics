select
    order_date,
    count(*)                       as orders,
    count(distinct customer_id)    as customers,
    sum(order_total)               as revenue,
    round(avg(order_total), 2)     as avg_order_value,
    sum(sum(order_total)) over (
        partition by date_trunc('month', order_date)
        order by order_date
    )                              as month_to_date_revenue
from {{ ref('fct_orders') }}
where is_revenue_order
group by order_date
