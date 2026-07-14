-- Sipariş kalemi graini: fiyat/navlun/gelir analizlerinin ana fact tablosu.
select
    oi.order_id, oi.order_item_id,
    oi.product_id, oi.seller_id, o.customer_id,
    cast(strftime(o.order_purchase_timestamp, '%Y%m%d') as integer) as purchase_date_key,
    o.order_status,
    oi.price, oi.freight_value,
    oi.price + oi.freight_value as gross_revenue
from {{ ref('stg_order_items') }} oi
join {{ ref('stg_orders') }} o using (order_id)
