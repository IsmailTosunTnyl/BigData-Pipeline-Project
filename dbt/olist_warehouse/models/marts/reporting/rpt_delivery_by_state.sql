-- Business question: "Average delivery time by state"
-- fact_orders x dim_customers, delivered orders only (delivery_days is null
-- otherwise). Also reports how deliveries compare to the promised estimate.

select
    c.state,
    round(avg(f.delivery_days)::numeric, 1)                 as avg_delivery_days,
    round(avg(f.delivered_vs_estimate_days)::numeric, 1)    as avg_days_before_estimate,
    count(*)                                                as delivered_orders
from {{ ref('fact_orders') }} f
join {{ ref('dim_customers') }} c using (customer_id)
where f.order_status = 'delivered'
  and f.delivery_days is not null
group by c.state
order by avg_delivery_days desc
