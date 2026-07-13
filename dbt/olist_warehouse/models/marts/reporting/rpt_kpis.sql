-- Headline KPIs for the dashboard's stat tiles (single-row view).

select
    (select sum(items_total) from {{ ref('fact_orders') }}
     where order_status not in ('canceled', 'unavailable'))       as total_revenue,
    (select count(*) from {{ ref('fact_orders') }})               as total_orders,
    (select count(distinct customer_unique_id)
     from {{ ref('dim_customers') }})                             as total_customers,
    (select round(avg(review_score), 2)
     from {{ ref('fact_orders') }} where review_score is not null) as avg_review_score,
    (select round(avg(delivery_days)::numeric, 1)
     from {{ ref('fact_orders') }}
     where order_status = 'delivered' and delivery_days is not null) as avg_delivery_days
