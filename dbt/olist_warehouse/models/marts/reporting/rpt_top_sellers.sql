-- Business question: "Top-performing sellers"
-- fact_order_items x dim_sellers, with revenue, volume and service quality
-- (avg review of their orders) so "performing" can mean more than turnover.

select
    s.seller_id,
    s.city,
    s.state,
    sum(oi.price)                    as revenue,
    count(*)                         as items_sold,
    count(distinct oi.order_id)      as orders,
    round(avg(oi.review_score), 2)   as avg_review_score
from {{ ref('fact_order_items') }} oi
join {{ ref('dim_sellers') }} s using (seller_id)
where oi.order_status not in ('canceled', 'unavailable')
group by s.seller_id, s.city, s.state
order by revenue desc
