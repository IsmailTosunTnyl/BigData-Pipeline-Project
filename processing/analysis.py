"""
Phase 1 — Ingest: read the 9 Olist CSV tables and write them to HDFS as Parquet.

Run inside the spark-master container (the repo is mounted at /app):

    docker exec spark-master /spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        /app/processing/analysis.py

Input:   /app/data/raw/*.csv          (local, mounted into master and worker)
Output:  hdfs://namenode:9000/olist/<table>/   (Parquet)
"""

import time

from pyspark.sql import SparkSession

RAW_DIR = "file:///app/data/raw"
HDFS_BASE = "hdfs://namenode:9000/olist"

# CSV file -> table name used for the HDFS directory (and later for Superset)
TABLES = {
    "olist_customers_dataset.csv": "customers",
    "olist_geolocation_dataset.csv": "geolocation",
    "olist_order_items_dataset.csv": "order_items",
    "olist_order_payments_dataset.csv": "order_payments",
    "olist_order_reviews_dataset.csv": "order_reviews",
    "olist_orders_dataset.csv": "orders",
    "olist_products_dataset.csv": "products",
    "olist_sellers_dataset.csv": "sellers",
    "product_category_name_translation.csv": "product_category_translation",
}

# Only the reviews CSV embeds quoted multi-line free text; multiLine parsing
# prevents Spark from splitting a file across tasks, so keep it targeted.
MULTILINE_FILES = {"olist_order_reviews_dataset.csv"}


def main():
    spark = (
        SparkSession.builder
        .appName("olist-phase1-csv-to-parquet")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    summary = []
    start = time.time()

    for csv_file, table in TABLES.items():
        src = f"{RAW_DIR}/{csv_file}"
        dst = f"{HDFS_BASE}/{table}"

        reader = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .option("quote", '"')
            .option("escape", '"')
        )
        if csv_file in MULTILINE_FILES:
            reader = reader.option("multiLine", True)
        df = reader.csv(src)

        df.write.mode("overwrite").parquet(dst)

        rows = spark.read.parquet(dst).count()
        summary.append((table, rows, len(df.columns)))
        print(f"[OK] {csv_file:<45} -> {dst}  ({rows} rows, {len(df.columns)} cols)")

    print("\n=== Ingest summary ===")
    print(f"{'table':<32} {'rows':>10} {'cols':>5}")
    for table, rows, cols in summary:
        print(f"{table:<32} {rows:>10} {cols:>5}")
    print(f"\nDone in {time.time() - start:.1f}s")

    spark.stop()


if __name__ == "__main__":
    main()
