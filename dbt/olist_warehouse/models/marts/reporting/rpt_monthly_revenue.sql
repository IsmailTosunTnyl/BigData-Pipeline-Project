-- Business question: "Monthly revenue"
-- fact_orders x dim_date. Revenue = item totals of orders that were not
-- canceled/unavailable (the standard GMV definition; freight is reported
-- separately so the two can be compared).

select
    d.year_month,
    d.year,
    d.month,
    min(d.date_day)                as month_start,
    sum(f.items_total)             as revenue,
    sum(f.freight_total)           as freight,
    count(*)                       as orders
from {{ ref('fact_orders') }} f
join {{ ref('dim_date') }} d on f.order_date_key = d.date_key
where f.order_status not in ('canceled', 'unavailable')
group by d.year_month, d.year, d.month
order by d.year_month
