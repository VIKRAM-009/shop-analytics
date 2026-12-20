with source as (
    select * from {{ ref('raw_payments') }}
)

select
    payment_id,
    order_id,
    lower(payment_method)                   as payment_method,
    {{ cents_to_currency('amount_cents') }} as amount,
    cast(created_at as timestamp)           as paid_at
from source
