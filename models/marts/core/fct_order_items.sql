{{
    config(
        materialized='incremental',
        unique_key='order_item_id',
        on_schema_change='append_new_columns'
    )
}}

-- Incremental: on later runs only rows for orders newer than what is loaded are processed.
select
    items.order_item_id,
    items.order_id,
    orders.order_date,
    orders.customer_id,
    items.product_id,
    items.product_name,
    items.category,
    items.quantity,
    items.unit_price,
    items.line_total
from {{ ref('int_order_items_enriched') }} as items
inner join {{ ref('stg_orders') }} as orders
    on items.order_id = orders.order_id

{% if is_incremental() %}
where orders.order_date >= (select coalesce(max(order_date), date '1900-01-01') from {{ this }})
{% endif %}
