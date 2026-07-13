-- Business question: "Sales by customer state"
-- fact_orders x dim_customers.

select
    c.state,
    sum(f.items_total)                       as revenue,
    count(*)                                 as orders,
    count(distinct c.customer_unique_id)     as customers
from {{ ref('fact_orders') }} f
join {{ ref('dim_customers') }} c using (customer_id)
where f.order_status not in ('canceled', 'unavailable')
group by c.state
order by revenue desc
