-- Gold: item-grain fact — one row per order line.
--
-- This is the workhorse fact table: revenue by category, top sellers and
-- review-by-category questions all live at item grain because that's where
-- product_id and seller_id attach. The order's review score is denormalized
-- onto each line so category/seller review questions don't need a second
-- fact join.

select
    md5(oi.order_id || '-' || oi.order_item_id)                as order_item_key,
    oi.order_id,
    oi.order_item_id,
    o.customer_id,
    oi.product_id,
    oi.seller_id,
    to_char(o.order_purchase_timestamp, 'YYYYMMDD')::int       as order_date_key,
    o.order_purchase_timestamp,
    o.order_status,
    oi.price,
    oi.freight_value,
    (oi.price + oi.freight_value)::numeric(12, 2)              as item_total,
    r.review_score
from {{ ref('stg_order_items') }} oi
join {{ ref('stg_orders') }} o using (order_id)
left join {{ ref('stg_order_reviews') }} r using (order_id)
