-- İş sorusu: Ödeme yöntemi trendleri | Fact: fact_payments | Dimension: dim_date
select d.year_month, f.payment_type,
       round(sum(f.payment_value), 2) as total_value,
       count(*) as payments
from {{ ref('fact_payments') }} f
join {{ ref('dim_date') }} d on f.purchase_date_key = d.date_key
group by 1, 2 order by 1, 2
