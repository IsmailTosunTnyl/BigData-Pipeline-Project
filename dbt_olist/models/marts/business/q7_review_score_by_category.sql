-- İş sorusu: Kategori bazlı ortalama review skoru | Fact: fact_reviews (+fact_order_items) | Dimension: dim_product
select p.category_en,
       round(avg(r.review_score), 2) as avg_score,
       count(*) as reviews
from {{ ref('fact_reviews') }} r
join {{ ref('fact_order_items') }} f using (order_id)
join {{ ref('dim_product') }} p using (product_id)
group by 1 having count(*) >= 30 order by avg_score desc
