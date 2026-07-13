"""
Bronze ingestion — the first hop of the medallion architecture.

Reads the 9 raw Olist CSVs and lands them *unmodified* in the data lake
(MinIO) as Parquet, one prefix per table:

    s3a://olist-lake/bronze/<table>/

Bronze rules (why this job is deliberately dumb):
  * No cleaning, no renames, no business logic — bronze is the immutable,
    replayable copy of what the source system gave us. If a downstream rule
    changes, we rebuild silver/gold from bronze instead of re-downloading.
  * Only two audit columns are added (_ingested_at, _source_file) so every
    row can be traced back to its load and origin file.

Run inside a Spark container (the repo is mounted at /app):

    spark-submit --master spark://spark-master:7077 \
        --jars /app/docker/jars/hadoop-aws-3.3.2.jar,/app/docker/jars/aws-java-sdk-bundle-1.11.1026.jar \
        /app/ingestion/ingest_bronze.py

Config comes from env vars (defaults match docker-compose-minio.yml):
    MINIO_ENDPOINT   default http://minio:9000
    MINIO_ACCESS_KEY default minioadmin
    MINIO_SECRET_KEY default minioadmin
    LAKE_BUCKET      default olist-lake
"""

import os
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

RAW_DIR = "file:///app/data/raw"

MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.environ.get("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.environ.get("MINIO_SECRET_KEY", "minioadmin")
LAKE_BUCKET = os.environ.get("LAKE_BUCKET", "olist-lake")

BRONZE_BASE = f"s3a://{LAKE_BUCKET}/bronze"

# CSV file -> bronze table name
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


def build_spark():
    return (
        SparkSession.builder
        .appName("olist-bronze-ingest")
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        # MinIO is reached by hostname, not AWS-style bucket subdomains
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )


def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    summary = []
    start = time.time()

    for csv_file, table in TABLES.items():
        src = f"{RAW_DIR}/{csv_file}"
        dst = f"{BRONZE_BASE}/{table}"

        reader = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .option("quote", '"')
            .option("escape", '"')
        )
        if csv_file in MULTILINE_FILES:
            reader = reader.option("multiLine", True)

        df = (
            reader.csv(src)
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.lit(csv_file))
        )

        df.write.mode("overwrite").parquet(dst)

        rows = spark.read.parquet(dst).count()
        summary.append((table, rows))
        print(f"[OK] {csv_file:<45} -> {dst}  ({rows} rows)")

    print("\n=== Bronze ingest summary ===")
    for table, rows in summary:
        print(f"{table:<32} {rows:>10}")
    print(f"\nDone in {time.time() - start:.1f}s")

    spark.stop()


if __name__ == "__main__":
    main()
