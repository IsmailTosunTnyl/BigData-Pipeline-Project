

SELECT 
    customer_id,
    customer_unique_id,
    UPPER(TRIM(customer_city)) AS customer_city,
    UPPER(TRIM(customer_state)) AS customer_state
FROM default.bronze_customers
WHERE customer_id IS NOT NULL