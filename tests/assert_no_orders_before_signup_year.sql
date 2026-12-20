-- Sanity check: no order should be dated before 2024 (the shop opened then).
select *
from {{ ref('fct_orders') }}
where order_date < date '2024-01-01'
