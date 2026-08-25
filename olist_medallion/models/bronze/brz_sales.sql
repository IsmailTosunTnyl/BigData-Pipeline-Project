{{ config(materialized='view') }}

SELECT * 
FROM {{ source('raw_olist', 'fact_sales_final') }}