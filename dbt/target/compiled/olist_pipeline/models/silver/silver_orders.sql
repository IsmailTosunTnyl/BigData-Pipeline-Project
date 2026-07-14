

SELECT 
    order_id,
    customer_id,
    order_status,
    CAST(order_purchase_timestamp AS TIMESTAMP) AS purchase_timestamp
FROM default.bronze_orders
WHERE order_status IS NOT NULL 
  AND order_id IS NOT NULL