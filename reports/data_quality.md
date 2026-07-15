# Data Quality Report — Olist Raw Tables

## 1. Row counts, primary-key duplicates, full-row duplicates

| Table | Rows | Distinct PK | PK Duplicates | Full-row duplicates |
|---|---:|---:|---:|---:|
| orders | 99441 | 99441 | 0 | 0 |
| order_items | 112650 | n/a (composite) | n/a | 0 |
| payments | 103886 | n/a (composite) | n/a | 0 |
| reviews | 100000 | 99173 | 827 | 0 |
| customers | 99441 | 99441 | 0 | 0 |
| sellers | 3095 | 3095 | 0 | 0 |
| products | 32951 | 32951 | 0 | 0 |
| category_translation | 71 | 71 | 0 | 0 |

## 2. Composite-key checks

- `order_items` grain (order_id, order_item_id): 112650 rows, 112650 distinct → 0 duplicate composite keys
- `payments` grain (order_id, payment_sequential): 103886 rows, 103886 distinct → 0 duplicate composite keys

- `customers`: 99441 customer_id rows but only 96096 distinct `customer_unique_id` → 3345 rows belong to repeat customers (customer_id is really an *order-level* surrogate, not a person-level key).
- `reviews`: 100000 rows but only 99441 distinct `order_id` → 559 orders have more than one review row.

## 3. Null / missing-value checks on key columns

| Table.Column | Nulls | % of rows |
|---|---:|---:|
| orders.order_approved_at | 160 | 0.2% |
| orders.order_delivered_carrier_date | 1783 | 1.8% |
| orders.order_delivered_customer_date | 2965 | 3.0% |
| products.product_category_name | 610 | 1.9% |
| products.product_weight_g | 2 | 0.0% |
| reviews.review_comment_message | 58245 | 58.2% |

## 4. Referential integrity

- order_items with `order_id` not present in orders: 0
- order_items with `product_id` not present in products: 0
- product categories in `products` with no English translation row: 2
