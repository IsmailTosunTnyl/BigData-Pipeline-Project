-- İş sorusu: Kategori bazlı gelir | Fact: fact_order_items | Dimension: dim_product
select p.category_en, round(sum(f.gross_revenue), 2) as revenue,
       count(*) as items_sold
from {{ ref('fact_order_items') }} f
join {{ ref('dim_product') }} p using (product_id)
where f.order_status not in ('canceled', 'unavailable')
group by 1 order by revenue desc
