{{ config(materialized='view') }}

SELECT * 
FROM {{ ref('slv_sales') }}