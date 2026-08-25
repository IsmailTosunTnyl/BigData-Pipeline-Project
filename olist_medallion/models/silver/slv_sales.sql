{{ config(materialized='view') }}

SELECT * 
FROM {{ ref('brz_sales') }}
WHERE order_id IS NOT NULL 
  AND customer_id IS NOT NULL