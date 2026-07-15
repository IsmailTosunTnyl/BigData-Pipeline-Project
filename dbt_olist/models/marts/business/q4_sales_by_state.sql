-- İş sorusu: Eyalet bazlı satış | Fact: fact_order_items | Dimension: dim_customer
select c.state, round(sum(f.gross_revenue), 2) as revenue,
       count(distinct f.order_id) as orders
from {{ ref('fact_order_items') }} f
join {{ ref('dim_customer') }} c using (customer_id)
where f.order_status not in ('canceled', 'unavailable')
group by 1 order by revenue desc
