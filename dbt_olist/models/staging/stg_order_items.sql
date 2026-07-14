select distinct * from {{ source('bronze', 'order_items') }}
