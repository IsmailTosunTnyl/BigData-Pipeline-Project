-- İş sorusu: Aylık gelir | Fact: fact_order_items | Dimension: dim_date
select d.year_month, round(sum(f.gross_revenue), 2) as revenue
from {{ ref('fact_order_items') }} f
join {{ ref('dim_date') }} d on f.purchase_date_key = d.date_key
where f.order_status not in ('canceled', 'unavailable')
group by 1 order by 1
