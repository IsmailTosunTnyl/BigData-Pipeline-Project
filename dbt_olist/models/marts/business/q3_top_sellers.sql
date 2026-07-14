-- İş sorusu: En iyi satıcılar | Fact: fact_order_items | Dimension: dim_seller
select s.seller_id, s.city, s.state,
       round(sum(f.gross_revenue), 2) as revenue,
       count(distinct f.order_id)     as orders
from {{ ref('fact_order_items') }} f
join {{ ref('dim_seller') }} s using (seller_id)
where f.order_status not in ('canceled', 'unavailable')
group by 1, 2, 3 order by revenue desc limit 50
