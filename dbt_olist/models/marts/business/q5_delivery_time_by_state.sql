-- İş sorusu: Eyalet bazlı ortalama teslimat süresi | Fact: fact_orders | Dimension: dim_customer
select c.state,
       round(avg(f.delivery_days), 1) as avg_delivery_days,
       count(*) as delivered_orders
from {{ ref('fact_orders') }} f
join {{ ref('dim_customer') }} c using (customer_id)
where f.delivery_days is not null and f.order_status = 'delivered'
group by 1 order by avg_delivery_days
