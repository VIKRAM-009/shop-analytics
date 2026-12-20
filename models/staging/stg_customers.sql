with source as (
    select * from {{ ref('raw_customers') }}
),

renamed as (
    select
        customer_id,
        trim(first_name)                          as first_name,
        trim(last_name)                           as last_name,
        trim(first_name) || ' ' || trim(last_name) as full_name,
        lower(trim(email))                        as email,
        upper(country_code)                       as country_code,
        cast(signup_date as date)                 as signup_date
    from source
)

select * from renamed
