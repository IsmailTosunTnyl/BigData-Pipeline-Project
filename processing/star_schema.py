"""
Phase 2 -- Build the star schema (dimensional model) described in
reports/REPORT.md, Section 5, from the cleaned Parquet tables produced
by processing/analysis.py.

Dimensions: dim_date, dim_customer, dim_seller, dim_product
Facts:      fact_order_items, fact_order_payments, fact_order_reviews,
            fact_orders

fact_orders is kept separate from fact_order_items on purpose -- delivery
time is an order-level measure, and folding it into the item-level fact
would multiply it once per item on multi-item orders.

Run inside the dev container (it has PySpark installed and sits on the
same Docker network as the Spark cluster and HDFS):

    docker exec -it olist-dev python processing/star_schema.py
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

SOURCE_DIR = "hdfs://namenode:9000/olist/parquet"
STAR_DIR = "hdfs://namenode:9000/olist/star"


def build_spark():
    return (
        SparkSession.builder
        .appName("olist-star-schema")
        .master("spark://spark-master:7077")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def read(spark, table_name):
    return spark.read.parquet(f"{SOURCE_DIR}/{table_name}")


def build_dim_date(orders):
    bounds = orders.select(
        F.to_date(F.min("order_purchase_timestamp")).alias("min_date"),
        F.to_date(F.max("order_purchase_timestamp")).alias("max_date"),
    )
    return (
        bounds
        .select(F.explode(F.sequence("min_date", "max_date", F.expr("interval 1 day"))).alias("full_date"))
        .withColumn("date_key", F.date_format("full_date", "yyyyMMdd").cast("int"))
        .withColumn("day", F.dayofmonth("full_date"))
        .withColumn("month", F.month("full_date"))
        .withColumn("month_name", F.date_format("full_date", "MMMM"))
        .withColumn("quarter", F.quarter("full_date"))
        .withColumn("year", F.year("full_date"))
        .withColumn("is_weekend", F.dayofweek("full_date").isin(1, 7))
        .dropDuplicates(["date_key"])
    )


def build_dim_customer(customers):
    return customers.select(
        "customer_id",
        "customer_unique_id",
        "customer_city",
        "customer_state",
        F.col("customer_zip_code_prefix").alias("customer_zip_prefix"),
    )


def build_dim_seller(sellers):
    return sellers.select(
        "seller_id",
        "seller_city",
        "seller_state",
        F.col("seller_zip_code_prefix").alias("seller_zip_prefix"),
    )


def build_dim_product(products, category_translation):
    return (
        products
        .join(category_translation, on="product_category_name", how="left")
        .select(
            "product_id",
            F.coalesce(
                "product_category_name_english", "product_category_name", F.lit("unknown")
            ).alias("product_category_name_english"),
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
        )
    )


def build_fact_order_items(order_items, orders):
    order_lookup = orders.select(
        "order_id",
        "customer_id",
        F.date_format("order_purchase_timestamp", "yyyyMMdd").cast("int").alias("order_date_key"),
    )
    return (
        order_items
        .join(order_lookup, on="order_id", how="left")
        .select(
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "customer_id",
            "order_date_key",
            "price",
            "freight_value",
        )
    )


def build_fact_order_payments(order_payments, orders):
    order_lookup = orders.select(
        "order_id",
        F.date_format("order_purchase_timestamp", "yyyyMMdd").cast("int").alias("order_date_key"),
    )
    return (
        order_payments
        .join(order_lookup, on="order_id", how="left")
        .select(
            "order_id",
            "payment_sequential",
            "payment_type",
            "payment_installments",
            "payment_value",
            "order_date_key",
        )
    )


def build_fact_order_reviews(order_reviews):
    # review_id is not guaranteed unique in the raw data (see REPORT.md
    # Section 8.1 -- 814 rows share a review_id with at least one other
    # row, each with a different order_id/review_score attached). We
    # resolve this with an explicit tie-break rule rather than leaving it
    # ambiguous: keep one row per review_id, preferring the most recently
    # created review (ties broken deterministically by order_id so the
    # result is reproducible run to run).
    dedup_window = Window.partitionBy("review_id").orderBy(
        F.col("review_creation_date").desc(), F.col("order_id").asc()
    )
    return (
        order_reviews
        .withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .select(
            "review_id",
            "order_id",
            "review_score",
            F.date_format("review_creation_date", "yyyyMMdd").cast("int").alias("review_date_key"),
        )
    )


def build_fact_orders(orders):
    return (
        orders
        .withColumn(
            "delivery_time_days",
            F.datediff("order_delivered_customer_date", "order_purchase_timestamp"),
        )
        .select(
            "order_id",
            "customer_id",
            "order_status",
            F.date_format("order_purchase_timestamp", "yyyyMMdd").cast("int").alias("order_date_key"),
            "delivery_time_days",
        )
    )


def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    orders = read(spark, "orders")
    order_items = read(spark, "order_items")
    order_payments = read(spark, "order_payments")
    order_reviews = read(spark, "order_reviews")
    customers = read(spark, "customers")
    sellers = read(spark, "sellers")
    products = read(spark, "products")
    category_translation = read(spark, "category_translation")

    tables = {
        "dim_date": build_dim_date(orders),
        "dim_customer": build_dim_customer(customers),
        "dim_seller": build_dim_seller(sellers),
        "dim_product": build_dim_product(products, category_translation),
        "fact_order_items": build_fact_order_items(order_items, orders),
        "fact_order_payments": build_fact_order_payments(order_payments, orders),
        "fact_order_reviews": build_fact_order_reviews(order_reviews),
        "fact_orders": build_fact_orders(orders),
    }

    print(f"Writing star schema to: {STAR_DIR}\n")
    for name, df in tables.items():
        out_path = f"{STAR_DIR}/{name}"
        df.write.mode("overwrite").parquet(out_path)
        print(f"{name:<20} rows={df.count():>8}  -> {out_path}")

    spark.stop()


if __name__ == "__main__":
    main()
