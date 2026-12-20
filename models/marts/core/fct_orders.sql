{{ config(materialized='table') }}

with orders as (
    select * from {{ ref('stg_orders') }}
),

order_totals as (
    select
        order_id,
        count(*)        as item_count,
        sum(quantity)   as unit_count,
        sum(line_total) as order_total
    from {{ ref('int_order_items_enriched') }}
    group by order_id
),

payments as (
    select * from {{ ref('int_payments_pivoted_to_orders') }}
)

select
    orders.order_id,
    orders.customer_id,
    orders.order_date,
    orders.status,
    coalesce(order_totals.item_count, 0)  as item_count,
    coalesce(order_totals.unit_count, 0)  as unit_count,
    coalesce(order_totals.order_total, 0) as order_total,
    coalesce(payments.total_paid, 0)      as amount_paid,
    payments.credit_card_amount,
    payments.upi_amount,
    payments.paypal_amount,
    payments.gift_card_amount,
    payments.payment_count,
    orders.status not in (
        {%- for s in var('excluded_order_statuses') -%}
        '{{ s }}'{% if not loop.last %}, {% endif %}
        {%- endfor -%}
    ) as is_revenue_order
from orders
left join order_totals using (order_id)
left join payments using (order_id)
