-- One row per order with payment amounts by method.
{%- set payment_methods = ['credit_card', 'upi', 'paypal', 'gift_card'] %}

select
    order_id,
    {%- for method in payment_methods %}
    sum(case when payment_method = '{{ method }}' then amount else 0 end) as {{ method }}_amount,
    {%- endfor %}
    sum(amount)   as total_paid,
    count(*)      as payment_count,
    max(paid_at)  as last_paid_at
from {{ ref('stg_payments') }}
group by order_id
