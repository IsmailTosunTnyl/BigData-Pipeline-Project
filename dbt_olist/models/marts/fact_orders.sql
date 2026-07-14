-- Sipariş graini: teslimat süresi analizlerinin ana fact tablosu.
select
    o.order_id, o.customer_id, o.order_status,
    cast(strftime(o.order_purchase_timestamp, '%Y%m%d') as integer) as purchase_date_key,
    date_diff('day', o.order_purchase_timestamp,
              o.order_delivered_customer_date)  as delivery_days,
    date_diff('day', o.order_purchase_timestamp,
              o.order_estimated_delivery_date)  as estimated_days
from {{ ref('stg_orders') }} o
