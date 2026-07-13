-- Business question: "Revenue by product category"
-- fact_order_items x dim_products (item grain — category attaches to items).

select
    p.category_name,
    sum(oi.price)          as revenue,
    count(*)               as items_sold,
    count(distinct oi.order_id) as orders
from {{ ref('fact_order_items') }} oi
join {{ ref('dim_products') }} p using (product_id)
where oi.order_status not in ('canceled', 'unavailable')
group by p.category_name
order by revenue desc
