-- Ad-hoc analysis: compile with `dbt compile`, then run the SQL in target/compiled/.
select full_name, country_code, total_orders, lifetime_value, customer_tier
from {{ ref('dim_customers') }}
order by lifetime_value desc
limit 10
