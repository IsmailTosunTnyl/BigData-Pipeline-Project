-- dbt version of fact_order_items: same grain (one row per order item),
-- same measures as processing/pipeline.py build_star().
with orders as (
    select
        order_id,
        customer_id,
        order_purchase_timestamp,
        order_delivered_customer_date
    from {{ source('silver', 'orders') }}
),

items as (
    select * from {{ source('silver', 'order_items') }}
)

select
    i.order_id,
    i.order_item_id,
    i.product_id,
    i.seller_id,
    o.customer_id,
    to_date(o.order_purchase_timestamp)                                  as order_purchase_date,
    i.price,
    i.freight_value,
    datediff(o.order_delivered_customer_date, o.order_purchase_timestamp) as delivery_days,
    year(o.order_purchase_timestamp)                                      as year,
    month(o.order_purchase_timestamp)                                     as month
from items i
join orders o on i.order_id = o.order_id
