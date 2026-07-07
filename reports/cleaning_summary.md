# Data Cleaning Summary

Generated automatically by `processing/pipeline.py` (CLEANED layer).

| Table | Issue | Decision | Rows affected | Rows before | Rows after |
|---|---|---|---|---|---|
| customers | null in critical column(s) ['customer_id', 'customer_unique_id'] | drop row | 0 | 99441 | 99441 |
| geolocation | null in critical column(s) ['geolocation_zip_code_prefix', 'geolocation_lat', 'geolocation_lng'] | drop row | 0 | 1000163 | 1000163 |
| order_items | null in critical column(s) ['order_id', 'product_id', 'seller_id', 'price'] | drop row | 0 | 112650 | 112650 |
| order_payments | null in critical column(s) ['order_id', 'payment_value'] | drop row | 0 | 103886 | 103886 |
| order_reviews | null in critical column(s) ['review_id', 'order_id', 'review_score'] | drop row | 0 | 99224 | 99224 |
| orders | null in critical column(s) ['order_id', 'customer_id', 'order_purchase_timestamp'] | drop row | 0 | 99441 | 99441 |
| products | null in critical column(s) ['product_id'] | drop row | 0 | 32951 | 32951 |
| sellers | null in critical column(s) ['seller_id'] | drop row | 0 | 3095 | 3095 |
| category_translation | null in critical column(s) ['product_category_name', 'product_category_name_english'] | drop row | 0 | 71 | 71 |
| geolocation | duplicate rows per zip prefix | 1 row per prefix: modal city/state, mean lat/lng | 981148 | 1000163 | 19015 |
| order_reviews | duplicate review_id | keep most recent answer per review_id | 814 | 99224 | 98410 |
| orders | delivered before purchase | drop row | 0 | 99441 | 99441 |
