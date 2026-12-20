with source as (
    select * from {{ ref('raw_products') }}
)

select
    product_id,
    product_name,
    lower(category)                       as category,
    price_cents,
    {{ cents_to_currency('price_cents') }} as price
from source
