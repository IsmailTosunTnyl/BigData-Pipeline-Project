"""Silver (temizlik/de-dup) ve Gold (star schema) katmanlarını DuckDB ile üretir.

Katman mantığı (ELT):
  bronze : ham CSV'lerin birebir Parquet kopyası (Spark yazar)
  silver : tipler düzeltilmiş, duplike kayıtlar temizlenmiş tablolar
  gold   : iş sorularına cevap veren star schema (fact + dimension) + hazır görünümler
"""
from __future__ import annotations

import duckdb

from .config import BRONZE_DIR, GOLD_DIR, SILVER_DIR

# ---------------------------------------------------------------- silver ----
SILVER_SQL = {
    # geolocation: ~1M satırın ~%26'sı birebir duplike; zip prefix'e indirgeriz
    "geolocation": """
        SELECT
            geolocation_zip_code_prefix                    AS zip_prefix,
            avg(geolocation_lat)                           AS lat,
            avg(geolocation_lng)                           AS lng,
            mode(geolocation_city)                         AS city,
            mode(geolocation_state)                        AS state
        FROM bronze_geolocation
        GROUP BY 1
    """,
    # reviews: aynı review_id birden çok siparişte tekrar edebiliyor
    "reviews": """
        SELECT * EXCLUDE (rn) FROM (
            SELECT *, row_number() OVER (
                PARTITION BY review_id
                ORDER BY review_answer_timestamp DESC
            ) AS rn
            FROM bronze_reviews
        ) WHERE rn = 1
    """,
    # products: İngilizce kategori adını ekle, eksikleri 'unknown' yap
    "products": """
        SELECT
            p.*,
            coalesce(t.product_category_name_english,
                     p.product_category_name, 'unknown') AS category_en
        FROM bronze_products p
        LEFT JOIN bronze_category_translation t USING (product_category_name)
    """,
    "orders": "SELECT DISTINCT * FROM bronze_orders",
    "order_items": "SELECT DISTINCT * FROM bronze_order_items",
    "payments": "SELECT DISTINCT * FROM bronze_payments",
    "customers": "SELECT DISTINCT * FROM bronze_customers",
    "sellers": "SELECT DISTINCT * FROM bronze_sellers",
    "category_translation": "SELECT DISTINCT * FROM bronze_category_translation",
}

# ------------------------------------------------------------------ gold ----
GOLD_SQL = {
    "dim_date": """
        SELECT
            cast(strftime(d, '%Y%m%d') AS INTEGER) AS date_key,
            d                                      AS full_date,
            year(d)                                AS year,
            month(d)                               AS month,
            strftime(d, '%Y-%m')                   AS year_month,
            dayofweek(d)                           AS day_of_week
        FROM (
            SELECT unnest(generate_series(DATE '2016-01-01',
                                          DATE '2018-12-31',
                                          INTERVAL 1 DAY))::DATE AS d
        )
    """,
    "dim_customer": """
        SELECT
            customer_id, customer_unique_id,
            customer_city AS city, customer_state AS state,
            customer_zip_code_prefix AS zip_prefix
        FROM silver_customers
    """,
    "dim_seller": """
        SELECT
            seller_id, seller_city AS city, seller_state AS state,
            seller_zip_code_prefix AS zip_prefix
        FROM silver_sellers
    """,
    "dim_product": """
        SELECT
            product_id, category_en,
            product_category_name AS category_pt,
            product_weight_g, product_length_cm,
            product_height_cm, product_width_cm
        FROM silver_products
    """,
    "dim_geo": "SELECT * FROM silver_geolocation",
    # sipariş kalemi graini: fiyat/navlun analizleri buradan
    "fact_order_items": """
        SELECT
            oi.order_id, oi.order_item_id,
            oi.product_id, oi.seller_id, o.customer_id,
            cast(strftime(o.order_purchase_timestamp, '%Y%m%d') AS INTEGER)
                AS purchase_date_key,
            o.order_status,
            oi.price, oi.freight_value,
            oi.price + oi.freight_value AS gross_revenue
        FROM silver_order_items oi
        JOIN silver_orders o USING (order_id)
    """,
    # sipariş graini: teslimat süreleri
    "fact_orders": """
        SELECT
            o.order_id, o.customer_id, o.order_status,
            cast(strftime(o.order_purchase_timestamp, '%Y%m%d') AS INTEGER)
                AS purchase_date_key,
            date_diff('day', o.order_purchase_timestamp,
                      o.order_delivered_customer_date)  AS delivery_days,
            date_diff('day', o.order_purchase_timestamp,
                      o.order_estimated_delivery_date)  AS estimated_days
        FROM silver_orders o
    """,
    "fact_payments": """
        SELECT
            p.order_id, p.payment_sequential, p.payment_type,
            p.payment_installments, p.payment_value,
            cast(strftime(o.order_purchase_timestamp, '%Y%m%d') AS INTEGER)
                AS purchase_date_key
        FROM silver_payments p
        JOIN silver_orders o USING (order_id)
    """,
    "fact_reviews": """
        SELECT
            r.review_id, r.order_id, r.review_score,
            cast(strftime(o.order_purchase_timestamp, '%Y%m%d') AS INTEGER)
                AS purchase_date_key
        FROM silver_reviews r
        JOIN silver_orders o USING (order_id)
    """,
}

# 7 iş sorusu: star schema üzerinden hazır cevap görünümleri
BUSINESS_VIEWS = {
    "q1_monthly_revenue": """
        SELECT d.year_month, round(sum(f.gross_revenue), 2) AS revenue
        FROM gold_fact_order_items f
        JOIN gold_dim_date d ON f.purchase_date_key = d.date_key
        WHERE f.order_status NOT IN ('canceled', 'unavailable')
        GROUP BY 1 ORDER BY 1
    """,
    "q2_revenue_by_category": """
        SELECT p.category_en, round(sum(f.gross_revenue), 2) AS revenue,
               count(*) AS items_sold
        FROM gold_fact_order_items f
        JOIN gold_dim_product p USING (product_id)
        WHERE f.order_status NOT IN ('canceled', 'unavailable')
        GROUP BY 1 ORDER BY revenue DESC
    """,
    "q3_top_sellers": """
        SELECT s.seller_id, s.city, s.state,
               round(sum(f.gross_revenue), 2) AS revenue,
               count(DISTINCT f.order_id)     AS orders
        FROM gold_fact_order_items f
        JOIN gold_dim_seller s USING (seller_id)
        WHERE f.order_status NOT IN ('canceled', 'unavailable')
        GROUP BY 1, 2, 3 ORDER BY revenue DESC LIMIT 50
    """,
    "q4_sales_by_state": """
        SELECT c.state, round(sum(f.gross_revenue), 2) AS revenue,
               count(DISTINCT f.order_id) AS orders
        FROM gold_fact_order_items f
        JOIN gold_dim_customer c USING (customer_id)
        WHERE f.order_status NOT IN ('canceled', 'unavailable')
        GROUP BY 1 ORDER BY revenue DESC
    """,
    "q5_delivery_time_by_state": """
        SELECT c.state,
               round(avg(f.delivery_days), 1) AS avg_delivery_days,
               count(*) AS delivered_orders
        FROM gold_fact_orders f
        JOIN gold_dim_customer c USING (customer_id)
        WHERE f.delivery_days IS NOT NULL AND f.order_status = 'delivered'
        GROUP BY 1 ORDER BY avg_delivery_days
    """,
    "q6_payment_trends": """
        SELECT d.year_month, f.payment_type,
               round(sum(f.payment_value), 2) AS total_value,
               count(*) AS payments
        FROM gold_fact_payments f
        JOIN gold_dim_date d ON f.purchase_date_key = d.date_key
        GROUP BY 1, 2 ORDER BY 1, 2
    """,
    "q7_review_score_by_category": """
        SELECT p.category_en,
               round(avg(r.review_score), 2) AS avg_score,
               count(*) AS reviews
        FROM gold_fact_reviews r
        JOIN gold_fact_order_items f USING (order_id)
        JOIN gold_dim_product p USING (product_id)
        GROUP BY 1 HAVING count(*) >= 30 ORDER BY avg_score DESC
    """,
}


def _register_layer(con: duckdb.DuckDBPyConnection, layer_dir, prefix: str) -> None:
    for path in sorted(layer_dir.iterdir()) if layer_dir.exists() else []:
        name = path.stem if path.is_file() else path.name
        glob = f"{path}/*.parquet" if path.is_dir() else str(path)
        con.execute(
            f"CREATE OR REPLACE VIEW {prefix}_{name} AS "
            f"SELECT * FROM read_parquet('{glob}')"
        )


def connect(read_only: bool = False) -> duckdb.DuckDBPyConnection:
    """Tüm katmanları view olarak kayıtlı bir in-memory DuckDB bağlantısı döner."""
    con = duckdb.connect()
    _register_layer(con, BRONZE_DIR, "bronze")
    _register_layer(con, SILVER_DIR, "silver")
    _register_layer(con, GOLD_DIR, "gold")
    return con


def build_silver_and_gold() -> None:
    con = connect()
    SILVER_DIR.mkdir(parents=True, exist_ok=True)
    GOLD_DIR.mkdir(parents=True, exist_ok=True)

    for table, sql in SILVER_SQL.items():
        out = SILVER_DIR / f"{table}.parquet"
        con.execute(f"COPY ({sql}) TO '{out}' (FORMAT PARQUET)")
        con.execute(
            f"CREATE OR REPLACE VIEW silver_{table} AS "
            f"SELECT * FROM read_parquet('{out}')"
        )
        n = con.execute(f"SELECT count(*) FROM silver_{table}").fetchone()[0]
        print(f"  silver.{table:<22} {n:>9,} satır")

    for table, sql in GOLD_SQL.items():
        out = GOLD_DIR / f"{table}.parquet"
        con.execute(f"COPY ({sql}) TO '{out}' (FORMAT PARQUET)")
        con.execute(
            f"CREATE OR REPLACE VIEW gold_{table} AS "
            f"SELECT * FROM read_parquet('{out}')"
        )
        n = con.execute(f"SELECT count(*) FROM gold_{table}").fetchone()[0]
        print(f"  gold.{table:<24} {n:>9,} satır")

    con.close()
