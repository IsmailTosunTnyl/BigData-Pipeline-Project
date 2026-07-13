-- Silver: order items, one row per (order_id, order_item_id).

select
    order_id,
    order_item_id,
    product_id,
    seller_id,
    shipping_limit_date,
    price::numeric(12, 2)          as price,
    freight_value::numeric(12, 2)  as freight_value
from {{ source('raw', 'order_items') }}
where order_id is not null
