select
    date_trunc('month', items.order_date) as revenue_month,
    items.category,
    sum(items.quantity)                   as units_sold,
    sum(items.line_total)                 as revenue
from {{ ref('fct_order_items') }} as items
inner join {{ ref('fct_orders') }} as orders
    on items.order_id = orders.order_id
where orders.is_revenue_order
group by 1, 2
