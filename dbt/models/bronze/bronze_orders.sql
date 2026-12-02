{{ config(materialized='table') }}

SELECT * FROM default.raw_orders