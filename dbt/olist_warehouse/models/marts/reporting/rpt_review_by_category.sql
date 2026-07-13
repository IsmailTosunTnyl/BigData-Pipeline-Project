-- Business question: "Average review score by category"
-- fact_order_items x dim_products, using the review score denormalized onto
-- item lines. Low-volume categories are kept but the count column lets the
-- dashboard filter them out.

select
    p.category_name,
    round(avg(oi.review_score), 2)    as avg_review_score,
    count(oi.review_score)            as reviewed_items,
    sum(oi.price)                     as revenue
from {{ ref('fact_order_items') }} oi
join {{ ref('dim_products') }} p using (product_id)
where oi.review_score is not null
group by p.category_name
having count(oi.review_score) >= 20
order by avg_review_score desc
