-- Gold: payment-grain fact — one row per payment record.
-- An order can be paid with several methods (e.g. card + voucher), so the
-- "payment method trends" question needs its own grain rather than a
-- payment_type column squashed onto fact_orders.

select
    md5(p.order_id || '-' || p.payment_sequential)             as payment_key,
    p.order_id,
    p.payment_sequential,
    p.payment_type,
    p.payment_installments,
    p.payment_value,
    to_char(o.order_purchase_timestamp, 'YYYYMMDD')::int       as order_date_key,
    o.order_purchase_timestamp,
    o.order_status
from {{ ref('stg_order_payments') }} p
join {{ ref('stg_orders') }} o using (order_id)
