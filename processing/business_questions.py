"""
Phase 2 -- Answer the 7 business questions in reports/REPORT.md Section 6
using the star schema built by processing/star_schema.py.

Each result set is small (a handful to a few dozen rows), so we pull it
into pandas and write one clean CSV per question -- no Spark part-file /
_SUCCESS noise to clean up.

Q7 note: an order can contain items from more than one product category.
We resolve the order->category bridge with a dropDuplicates() on
(order_id, category), which means an order with a multi-category basket
contributes its review score to every category it touched. This is the
same simplification flagged as a known limitation in REPORT.md Section 6.

Run inside the dev container, after star_schema.py has populated
hdfs://namenode:9000/olist/star:

    docker exec -it olist-dev python processing/business_questions.py
"""

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

STAR_DIR = "hdfs://namenode:9000/olist/star"
RESULTS_DIR = Path("/app/reports/business_question_results")


def build_spark():
    return (
        SparkSession.builder
        .appName("olist-business-questions")
        .master("spark://spark-master:7077")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def read(spark, table_name):
    return spark.read.parquet(f"{STAR_DIR}/{table_name}")


def save(name, pdf):
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    out_path = RESULTS_DIR / f"{name}.csv"
    pdf.to_csv(out_path, index=False)
    print(f"\n### {name}  ({len(pdf)} rows)")
    print(pdf.to_string(index=False))
    print(f"-> saved to {out_path}")


def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    dim_date = read(spark, "dim_date")
    dim_customer = read(spark, "dim_customer")
    dim_seller = read(spark, "dim_seller")
    dim_product = read(spark, "dim_product")
    fact_order_items = read(spark, "fact_order_items")
    fact_order_payments = read(spark, "fact_order_payments")
    fact_order_reviews = read(spark, "fact_order_reviews")
    fact_orders = read(spark, "fact_orders")

    # Q1: Monthly revenue trend
    q1 = (
        fact_order_items.join(dim_date, fact_order_items.order_date_key == dim_date.date_key)
        .groupBy("year", "month")
        .agg(F.round(F.sum("price"), 2).alias("revenue"))
        .orderBy("year", "month")
    ).toPandas()
    save("01_monthly_revenue", q1)

    # Q2: Revenue by product category
    q2 = (
        fact_order_items.join(dim_product, "product_id")
        .groupBy("product_category_name_english")
        .agg(
            F.round(F.sum("price"), 2).alias("revenue"),
            F.count("*").alias("items_sold"),
        )
        .orderBy(F.desc("revenue"))
    ).toPandas()
    save("02_revenue_by_category", q2)

    # Q3: Top 10 sellers by revenue
    q3 = (
        fact_order_items.join(dim_seller, "seller_id")
        .groupBy("seller_id", "seller_state")
        .agg(
            F.round(F.sum("price"), 2).alias("revenue"),
            F.countDistinct("order_id").alias("orders"),
        )
        .orderBy(F.desc("revenue"))
        .limit(10)
    ).toPandas()
    save("03_top_sellers", q3)

    # Q4: Sales by customer state
    q4 = (
        fact_order_items.join(dim_customer, "customer_id")
        .groupBy("customer_state")
        .agg(
            F.round(F.sum("price"), 2).alias("revenue"),
            F.countDistinct("order_id").alias("orders"),
        )
        .orderBy(F.desc("revenue"))
    ).toPandas()
    save("04_sales_by_state", q4)

    # Q5: Average delivery time by customer state (delivered orders only)
    q5 = (
        fact_orders.filter(F.col("delivery_time_days").isNotNull())
        .join(dim_customer, "customer_id")
        .groupBy("customer_state")
        .agg(
            F.round(F.avg("delivery_time_days"), 1).alias("avg_delivery_days"),
            F.count("*").alias("delivered_orders"),
        )
        .orderBy(F.desc("avg_delivery_days"))
    ).toPandas()
    save("05_delivery_time_by_state", q5)

    # Q6: Payment method trends over time
    q6 = (
        fact_order_payments.join(dim_date, fact_order_payments.order_date_key == dim_date.date_key)
        .groupBy("year", "month", "payment_type")
        .agg(
            F.round(F.sum("payment_value"), 2).alias("total_value"),
            F.count("*").alias("num_payments"),
        )
        .orderBy("year", "month", F.desc("total_value"))
    ).toPandas()
    save("06_payment_method_trends", q6)

    # Q7: Average review score by product category
    order_category_bridge = (
        fact_order_items.join(dim_product, "product_id")
        .select("order_id", "product_category_name_english")
        .dropDuplicates()
    )
    q7 = (
        fact_order_reviews.join(order_category_bridge, "order_id")
        .groupBy("product_category_name_english")
        .agg(
            F.round(F.avg("review_score"), 2).alias("avg_review_score"),
            F.count("*").alias("reviews"),
        )
        .orderBy(F.desc("avg_review_score"))
    ).toPandas()
    save("07_review_score_by_category", q7)

    spark.stop()


if __name__ == "__main__":
    main()
