{{ config(materialized='table') }}

SELECT 
    o.order_id,
    o.customer_id,
    c.customer_unique_id,
    o.order_status,
    o.purchase_timestamp,
    c.customer_city,
    c.customer_state
FROM {{ ref('silver_orders') }} o
LEFT JOIN {{ ref('silver_customers') }} c 
       ON o.customer_id = c.customer_id