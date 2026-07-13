-- Business question: "Payment method trends"
-- fact_payments x dim_date, monthly by payment type (payment grain, because
-- one order can mix methods). 'not_defined' records are excluded here.

select
    d.year_month,
    min(d.date_day)          as month_start,
    f.payment_type,
    sum(f.payment_value)     as payment_value,
    count(*)                 as payments
from {{ ref('fact_payments') }} f
join {{ ref('dim_date') }} d on f.order_date_key = d.date_key
where f.payment_type != 'not_defined'
group by d.year_month, f.payment_type
order by d.year_month, payment_value desc
