with customers as (
    select * from {{ ref('stg_customers') }}
),

customer_orders as (
    select
        customer_id,
        min(order_date)                                         as first_order_date,
        max(order_date)                                         as most_recent_order_date,
        count(*)                                                as total_orders,
        sum(case when is_revenue_order then order_total else 0 end) as lifetime_value
    from {{ ref('fct_orders') }}
    group by customer_id
)

select
    {{ surrogate_key(['customers.customer_id']) }} as customer_key,
    customers.customer_id,
    customers.full_name,
    customers.email,
    customers.country_code,
    customers.signup_date,
    customer_orders.first_order_date,
    customer_orders.most_recent_order_date,
    coalesce(customer_orders.total_orders, 0)   as total_orders,
    coalesce(customer_orders.lifetime_value, 0) as lifetime_value,
    case
        when coalesce(customer_orders.lifetime_value, 0) >= 500 then 'gold'
        when coalesce(customer_orders.lifetime_value, 0) >= 200 then 'silver'
        when coalesce(customer_orders.total_orders, 0) > 0      then 'bronze'
        else 'prospect'
    end as customer_tier
from customers
left join customer_orders using (customer_id)
