-- Simple mart: monthly revenue view over the dbt-built fact table
-- (same question as visualization/queries.sql #1).
select
    year,
    month,
    round(sum(price), 2) as revenue
from {{ ref('gold_fact_order_items') }}
group by year, month
