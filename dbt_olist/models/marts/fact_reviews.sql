select
    r.review_id, r.order_id, r.review_score,
    cast(strftime(o.order_purchase_timestamp, '%Y%m%d') as integer) as purchase_date_key
from {{ ref('stg_reviews') }} r
join {{ ref('stg_orders') }} o using (order_id)
