"""
Build the Olist star schema in DuckDB using three layers:

  Bronze (stg_*)  — raw CSVs loaded 1:1, only type casts. No business logic.
  Silver (cln_*)  — de-duplicated, null-handled, conformed. One clean row per business key.
  Gold   (dim_*/fact_*) — star schema: dimensions + fact tables, ready for BI queries.

This mirrors the staging -> intermediate -> marts convention dbt uses,
so the same logic can be lifted into a dbt project in Phase 3 almost unchanged.
"""
import duckdb
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RAW = ROOT / "data" / "raw"
DB = ROOT / "data" / "olist.duckdb"

DB.unlink(missing_ok=True)
con = duckdb.connect(str(DB))

# ---------------------------------------------------------------------------
# BRONZE — raw load, no transformation
# ---------------------------------------------------------------------------
con.execute(f"create table stg_orders as select * from read_csv_auto('{RAW}/olist_orders_dataset.csv')")
con.execute(f"create table stg_order_items as select * from read_csv_auto('{RAW}/olist_order_items_dataset.csv')")
con.execute(f"create table stg_payments as select * from read_csv_auto('{RAW}/olist_order_payments_dataset.csv')")
con.execute(f"create table stg_reviews as select * from read_csv_auto('{RAW}/olist_order_reviews_dataset.csv')")
con.execute(f"create table stg_customers as select * from read_csv_auto('{RAW}/olist_customers_dataset.csv')")
con.execute(f"create table stg_sellers as select * from read_csv_auto('{RAW}/olist_sellers_dataset.csv')")
con.execute(f"create table stg_products as select * from read_csv_auto('{RAW}/olist_products_dataset.csv')")
con.execute(f"create table stg_category_translation as select * from read_csv_auto('{RAW}/product_category_name_translation.csv')")

# ---------------------------------------------------------------------------
# SILVER — de-duplicate & conform
# ---------------------------------------------------------------------------

# orders: PK is clean (0 dupes found in QA), just cast timestamps
con.execute("""
    create table cln_orders as
    select
        order_id,
        customer_id,
        order_status,
        cast(order_purchase_timestamp as timestamp) as order_purchase_ts,
        cast(order_approved_at as timestamp) as order_approved_ts,
        cast(order_delivered_carrier_date as timestamp) as order_delivered_carrier_ts,
        cast(order_delivered_customer_date as timestamp) as order_delivered_customer_ts,
        cast(order_estimated_delivery_date as timestamp) as order_estimated_delivery_ts
    from stg_orders
""")

# order_items: composite PK already unique, keep as is
con.execute("""
    create table cln_order_items as
    select order_id, order_item_id, product_id, seller_id,
           cast(shipping_limit_date as timestamp) as shipping_limit_ts,
           price, freight_value
    from stg_order_items
""")

con.execute("""
    create table cln_payments as
    select order_id, payment_sequential, payment_type, payment_installments, payment_value
    from stg_payments
""")

# reviews: QA found 827 duplicate review_id and 559 orders with >1 review row.
# De-dup rule: keep the most recently ANSWERED review per order_id (most complete / final record).
con.execute("""
    create table cln_reviews as
    select * exclude (rn) from (
        select
            review_id, order_id, review_score,
            review_comment_title, review_comment_message,
            cast(review_creation_date as timestamp) as review_creation_ts,
            cast(review_answer_timestamp as timestamp) as review_answer_ts,
            row_number() over (
                partition by order_id
                order by cast(review_answer_timestamp as timestamp) desc, review_id desc
            ) as rn
        from stg_reviews
    )
    where rn = 1
""")

# customers: keep customer_id grain (order-level), flag repeat persons via customer_unique_id
con.execute("""
    create table cln_customers as
    select customer_id, customer_unique_id, customer_zip_code_prefix,
           customer_city, customer_state
    from stg_customers
""")

con.execute("""
    create table cln_sellers as
    select seller_id, seller_zip_code_prefix, seller_city, seller_state
    from stg_sellers
""")

# products: null category -> 'unknown', join English translation, fix 2 uncovered categories
con.execute("""
    create table cln_products as
    select
        p.product_id,
        coalesce(t.product_category_name_english, p.product_category_name, 'unknown') as category_english,
        p.product_weight_g, p.product_length_cm, p.product_height_cm, p.product_width_cm
    from stg_products p
    left join stg_category_translation t
        on p.product_category_name = t.product_category_name
""")

# ---------------------------------------------------------------------------
# GOLD — star schema (dimensions + facts)
# ---------------------------------------------------------------------------

con.execute("""
    create table dim_date as
    with all_ts as (
        select order_purchase_ts as ts from cln_orders where ts is not null
        union
        select order_delivered_customer_ts from cln_orders where order_delivered_customer_ts is not null
        union
        select review_creation_ts from cln_reviews where review_creation_ts is not null
    )
    select distinct
        cast(strftime(ts, '%Y%m%d') as integer) as date_key,
        cast(ts as date) as full_date,
        extract(year from ts) as year,
        extract(month from ts) as month,
        strftime(ts, '%Y-%m') as year_month,
        extract(quarter from ts) as quarter,
        dayofweek(ts) as day_of_week
    from all_ts
""")

con.execute("""
    create table dim_customer as
    select
        row_number() over (order by customer_id) as customer_key,
        customer_id, customer_unique_id, customer_zip_code_prefix,
        customer_city, customer_state
    from cln_customers
""")

con.execute("""
    create table dim_seller as
    select
        row_number() over (order by seller_id) as seller_key,
        seller_id, seller_zip_code_prefix, seller_city, seller_state
    from cln_sellers
""")

con.execute("""
    create table dim_product as
    select
        row_number() over (order by product_id) as product_key,
        product_id, category_english,
        product_weight_g, product_length_cm, product_height_cm, product_width_cm
    from cln_products
""")

con.execute("""
    create table dim_payment_type as
    select row_number() over (order by payment_type) as payment_type_key, payment_type
    from (select distinct payment_type from cln_payments)
""")

# FACT_ORDER_ITEMS — grain: one row per (order_id, order_item_id)
con.execute("""
    create table fact_order_items as
    select
        oi.order_id, oi.order_item_id,
        dc.customer_key, dp.product_key, ds.seller_key,
        cast(strftime(o.order_purchase_ts, '%Y%m%d') as integer) as order_date_key,
        o.order_status,
        oi.price, oi.freight_value,
        o.order_purchase_ts, o.order_delivered_customer_ts, o.order_estimated_delivery_ts,
        date_diff('day', o.order_purchase_ts, o.order_delivered_customer_ts) as delivery_days
    from cln_order_items oi
    join cln_orders o on o.order_id = oi.order_id
    join dim_customer dc on dc.customer_id = o.customer_id
    join dim_product dp on dp.product_id = oi.product_id
    join dim_seller ds on ds.seller_id = oi.seller_id
""")

# FACT_PAYMENTS — grain: one row per (order_id, payment_sequential)
con.execute("""
    create table fact_payments as
    select
        pay.order_id, pay.payment_sequential,
        dc.customer_key, dpt.payment_type_key,
        cast(strftime(o.order_purchase_ts, '%Y%m%d') as integer) as order_date_key,
        pay.payment_installments, pay.payment_value
    from cln_payments pay
    join cln_orders o on o.order_id = pay.order_id
    join dim_customer dc on dc.customer_id = o.customer_id
    join dim_payment_type dpt on dpt.payment_type = pay.payment_type
""")

# FACT_REVIEWS — grain: one row per order (after de-dup)
con.execute("""
    create table fact_reviews as
    select
        r.review_id, r.order_id,
        dc.customer_key,
        cast(strftime(r.review_creation_ts, '%Y%m%d') as integer) as review_date_key,
        r.review_score
    from cln_reviews r
    join cln_orders o on o.order_id = r.order_id
    join dim_customer dc on dc.customer_id = o.customer_id
""")

print("Row counts:")
for t in ["dim_date", "dim_customer", "dim_seller", "dim_product", "dim_payment_type",
          "fact_order_items", "fact_payments", "fact_reviews"]:
    n = con.execute(f"select count(*) from {t}").fetchone()[0]
    print(f"  {t:<20} {n}")

con.close()
print(f"\nStar schema built at {DB}")
