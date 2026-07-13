-- Gold: order-grain fact — one row per order.
--
-- Aggregates items and payments up to the order and derives the delivery
-- metrics used by the "average delivery time" and "sales by state"
-- questions. delivery_days is null until an order is actually delivered.

with items as (
    select
        order_id,
        count(*)                                  as items_count,
        sum(price)                                as items_total,
        sum(freight_value)                        as freight_total
    from {{ ref('stg_order_items') }}
    group by order_id
),

payments as (
    select
        order_id,
        sum(payment_value)                        as payment_total,
        max(payment_installments)                 as max_installments
    from {{ ref('stg_order_payments') }}
    group by order_id
)

select
    o.order_id,
    o.customer_id,
    to_char(o.order_purchase_timestamp, 'YYYYMMDD')::int          as order_date_key,
    o.order_purchase_timestamp,
    o.order_delivered_customer_date,
    o.order_status,
    coalesce(i.items_count, 0)                                    as items_count,
    coalesce(i.items_total, 0)::numeric(12, 2)                    as items_total,
    coalesce(i.freight_total, 0)::numeric(12, 2)                  as freight_total,
    coalesce(p.payment_total, 0)::numeric(12, 2)                  as payment_total,
    p.max_installments,
    r.review_score,
    extract(epoch from (o.order_delivered_customer_date
                        - o.order_purchase_timestamp)) / 86400.0  as delivery_days,
    extract(epoch from (o.order_estimated_delivery_date
                        - o.order_delivered_customer_date)) / 86400.0
                                                                  as delivered_vs_estimate_days
from {{ ref('stg_orders') }} o
left join items i using (order_id)
left join payments p using (order_id)
left join {{ ref('stg_order_reviews') }} r using (order_id)
