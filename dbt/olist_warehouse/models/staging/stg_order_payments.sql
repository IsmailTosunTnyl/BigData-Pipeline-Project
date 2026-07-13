-- Silver: payments, one row per (order_id, payment_sequential).
-- payment_type is standardized; 'not_defined' rows are kept (they are real
-- source records) and filtered where a report requires a known method.

select
    order_id,
    payment_sequential,
    lower(trim(payment_type))          as payment_type,
    payment_installments,
    payment_value::numeric(12, 2)      as payment_value
from {{ source('raw', 'order_payments') }}
where order_id is not null
