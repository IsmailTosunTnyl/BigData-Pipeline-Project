-- Silver: orders, one row per order.
-- Source is already unique on order_id; we standardize casing and keep the
-- full status lifecycle timestamps for delivery-time analysis.

select
    order_id,
    customer_id,
    lower(trim(order_status))        as order_status,
    order_purchase_timestamp,
    order_approved_at,
    order_delivered_carrier_date,
    order_delivered_customer_date,
    order_estimated_delivery_date
from {{ source('raw', 'orders') }}
where order_id is not null
