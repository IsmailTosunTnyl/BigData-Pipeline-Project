{{ config(materialized='table') }}

SELECT 
    customer_id,
    customer_unique_id,
    UPPER(TRIM(customer_city)) AS customer_city,
    UPPER(TRIM(customer_state)) AS customer_state
FROM {{ ref('bronze_customers') }}
WHERE customer_id IS NOT NULL