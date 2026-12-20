with products as (
    select * from {{ ref('stg_products') }}
),

sales as (
    select
        product_id,
        sum(quantity)   as units_sold,
        sum(line_total) as gross_sales
    from {{ ref('fct_order_items') }}
    group by product_id
)

select
    products.product_id,
    products.product_name,
    products.category,
    products.price,
    coalesce(sales.units_sold, 0)  as units_sold,
    coalesce(sales.gross_sales, 0) as gross_sales,
    rank() over (order by coalesce(sales.gross_sales, 0) desc) as sales_rank
from products
left join sales using (product_id)
