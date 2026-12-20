-- Completed orders must be fully paid: payments should equal the item total.
-- Returns failing rows (test passes when 0 rows).
select
    order_id,
    order_total,
    amount_paid
from {{ ref('fct_orders') }}
where status = 'completed'
  and abs(order_total - amount_paid) > 0.01
