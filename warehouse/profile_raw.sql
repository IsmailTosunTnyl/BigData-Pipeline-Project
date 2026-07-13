-- Data-quality profile of the RAW layer (Phase 2 study: "is the data clean?")
-- Run:  docker exec -i warehouse-db psql -U olist -d olist < warehouse/profile_raw.sql

\echo '=== 1. Exact duplicate rows per table ==='
select 'geolocation' as table_name,
       count(*) - (select count(*) from (select distinct * from raw.geolocation) d) as duplicate_rows,
       count(*) as total_rows
from raw.geolocation
union all
select 'orders', count(*) - (select count(*) from (select distinct * from raw.orders) d), count(*) from raw.orders
union all
select 'order_items', count(*) - (select count(*) from (select distinct * from raw.order_items) d), count(*) from raw.order_items
union all
select 'customers', count(*) - (select count(*) from (select distinct * from raw.customers) d), count(*) from raw.customers;

\echo ''
\echo '=== 2. Reviews: duplicate keys ==='
select
    (select count(*) from raw.order_reviews)                                          as total_reviews,
    (select count(*) from (select review_id from raw.order_reviews
                           group by review_id having count(*) > 1) d)                 as review_ids_on_multiple_orders,
    (select count(*) from (select order_id from raw.order_reviews
                           group by order_id having count(*) > 1) d)                  as orders_with_multiple_reviews;

\echo ''
\echo '=== 3. Geolocation: rows vs unique ZIP prefixes ==='
select count(*) as total_rows,
       count(distinct geolocation_zip_code_prefix) as unique_zip_prefixes
from raw.geolocation;

\echo ''
\echo '=== 4. Null rates in analytically relevant columns ==='
select
    (select count(*) from raw.orders where order_delivered_customer_date is null)    as orders_without_delivery_date,
    (select count(*) from raw.orders where order_approved_at is null)                as orders_without_approval,
    (select count(*) from raw.products where product_category_name is null
                                          or product_category_name = '')             as products_without_category,
    (select count(*) from raw.order_reviews where review_comment_message is null)    as reviews_without_comment;

\echo ''
\echo '=== 5. Referential integrity of the raw data ==='
select
    (select count(*) from raw.order_items oi
     where not exists (select 1 from raw.products p where p.product_id = oi.product_id))   as items_with_unknown_product,
    (select count(*) from raw.order_items oi
     where not exists (select 1 from raw.orders o where o.order_id = oi.order_id))         as items_with_unknown_order,
    (select count(*) from raw.orders o
     where not exists (select 1 from raw.customers c where c.customer_id = o.customer_id)) as orders_with_unknown_customer,
    (select count(*) from raw.products p
     where p.product_category_name is not null and p.product_category_name != ''
       and not exists (select 1 from raw.product_category_translation t
                       where t.product_category_name = p.product_category_name))           as products_with_untranslated_category;

\echo ''
\echo '=== 6. Customer identity: order-scoped ids vs real people ==='
select count(*)                          as customer_ids,
       count(distinct customer_unique_id) as unique_people,
       count(*) - count(distinct customer_unique_id) as repeat_purchase_aliases
from raw.customers;

\echo ''
\echo '=== 7. Order status distribution ==='
select order_status, count(*) as orders
from raw.orders group by order_status order by orders desc;
