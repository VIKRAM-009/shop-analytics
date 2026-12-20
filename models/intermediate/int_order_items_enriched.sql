-- Line items joined to product info, with line totals.
select
    oi.order_item_id,
    oi.order_id,
    oi.product_id,
    p.product_name,
    p.category,
    oi.quantity,
    p.price                 as unit_price,
    oi.quantity * p.price   as line_total
from {{ ref('stg_order_items') }} as oi
left join {{ ref('stg_products') }} as p
    on oi.product_id = p.product_id
