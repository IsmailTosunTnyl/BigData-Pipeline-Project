-- Analytics queries for the Olist star schema (/olist/star/).
-- Each query answers one dashboard question in Superset; the comment above
-- each query lists the fact and dimension tables it uses.

-- 1. Monthly revenue
-- Uses: fact_order_items + dim_date
SELECT d.year,
       d.month,
       ROUND(SUM(f.price), 2) AS revenue
FROM fact_order_items f
JOIN dim_date d ON f.order_purchase_date = d.date
GROUP BY d.year, d.month
ORDER BY d.year, d.month;

-- 2. Revenue by product category
-- Uses: fact_order_items + dim_product
SELECT p.category_name_english AS category,
       ROUND(SUM(f.price), 2)  AS revenue
FROM fact_order_items f
JOIN dim_product p ON f.product_id = p.product_id
GROUP BY p.category_name_english
ORDER BY revenue DESC;

-- 3. Top 10 sellers by revenue
-- Uses: fact_order_items + dim_seller
SELECT s.seller_id,
       s.city,
       s.state,
       ROUND(SUM(f.price), 2)     AS revenue,
       COUNT(DISTINCT f.order_id) AS order_count
FROM fact_order_items f
JOIN dim_seller s ON f.seller_id = s.seller_id
GROUP BY s.seller_id, s.city, s.state
ORDER BY revenue DESC
LIMIT 10;

-- 4. Sales by customer state
-- Uses: fact_order_items + dim_customer
SELECT c.state,
       COUNT(DISTINCT f.order_id) AS order_count,
       ROUND(SUM(f.price), 2)     AS revenue
FROM fact_order_items f
JOIN dim_customer c ON f.customer_id = c.customer_id
GROUP BY c.state
ORDER BY revenue DESC;

-- 5. Average delivery time (days) by customer state
-- Uses: fact_order_items + dim_customer
SELECT c.state,
       ROUND(AVG(f.delivery_days), 1) AS avg_delivery_days
FROM fact_order_items f
JOIN dim_customer c ON f.customer_id = c.customer_id
WHERE f.delivery_days IS NOT NULL
GROUP BY c.state
ORDER BY avg_delivery_days DESC;

-- 6. Payment method trends over time
-- Uses: fact_payments + dim_date
SELECT d.year,
       d.month,
       f.payment_type,
       ROUND(SUM(f.payment_value), 2) AS total_paid,
       COUNT(*)                       AS payment_count
FROM fact_payments f
JOIN dim_date d ON f.order_purchase_date = d.date
GROUP BY d.year, d.month, f.payment_type
ORDER BY d.year, d.month, total_paid DESC;

-- 7. Average review score by product category
-- Uses: fact_reviews + fact_order_items + dim_product
-- (reviews are per order; DISTINCT keeps one row per order-product pair so a
--  review is counted once per product in the order)
SELECT p.category_name_english      AS category,
       ROUND(AVG(r.review_score), 2) AS avg_review_score,
       COUNT(*)                      AS review_count
FROM fact_reviews r
JOIN (SELECT DISTINCT order_id, product_id FROM fact_order_items) oi
  ON r.order_id = oi.order_id
JOIN dim_product p ON oi.product_id = p.product_id
GROUP BY p.category_name_english
ORDER BY avg_review_score DESC;
