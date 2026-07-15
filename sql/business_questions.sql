-- ============================================================================
-- Business Questions — run against the Gold star schema (data/olist.duckdb)
-- ============================================================================

-- Q1: Monthly revenue
-- Fact: fact_order_items | Dimension: dim_date
select d.year_month,
       round(sum(f.price), 2) as revenue
from fact_order_items f
join dim_date d on d.date_key = f.order_date_key
group by d.year_month
order by d.year_month;

-- Q2: Revenue by product category
-- Fact: fact_order_items | Dimension: dim_product
select p.category_english,
       round(sum(f.price), 2) as revenue,
       count(*) as items_sold
from fact_order_items f
join dim_product p on p.product_key = f.product_key
group by p.category_english
order by revenue desc
limit 15;

-- Q3: Top-performing sellers
-- Fact: fact_order_items | Dimension: dim_seller
select s.seller_id, s.seller_state,
       round(sum(f.price), 2) as revenue,
       count(distinct f.order_id) as orders,
       count(*) as items_sold
from fact_order_items f
join dim_seller s on s.seller_key = f.seller_key
group by s.seller_id, s.seller_state
order by revenue desc
limit 10;

-- Q4: Sales by customer state
-- Fact: fact_order_items | Dimension: dim_customer
select c.customer_state,
       round(sum(f.price), 2) as revenue,
       count(distinct f.order_id) as orders
from fact_order_items f
join dim_customer c on c.customer_key = f.customer_key
group by c.customer_state
order by revenue desc;

-- Q5: Average delivery time (days) by customer state
-- Fact: fact_order_items | Dimension: dim_customer
select c.customer_state,
       round(avg(f.delivery_days), 1) as avg_delivery_days,
       count(distinct f.order_id) as delivered_orders
from fact_order_items f
join dim_customer c on c.customer_key = f.customer_key
where f.delivery_days is not null
group by c.customer_state
order by avg_delivery_days desc;

-- Q6: Payment method trends (share of payment value by type, by year-month)
-- Fact: fact_payments | Dimensions: dim_payment_type, dim_date
select d.year_month, pt.payment_type,
       round(sum(f.payment_value), 2) as total_value,
       count(*) as num_payments
from fact_payments f
join dim_payment_type pt on pt.payment_type_key = f.payment_type_key
join dim_date d on d.date_key = f.order_date_key
group by d.year_month, pt.payment_type
order by d.year_month, total_value desc;

-- Q7: Average review score by product category
-- Facts: fact_reviews joined to fact_order_items (via order_id) | Dimension: dim_product
select p.category_english,
       round(avg(r.review_score), 2) as avg_review_score,
       count(distinct r.order_id) as reviewed_orders
from fact_reviews r
join fact_order_items f on f.order_id = r.order_id
join dim_product p on p.product_key = f.product_key
group by p.category_english
order by avg_review_score desc
limit 15;
