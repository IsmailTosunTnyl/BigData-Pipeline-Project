"""
Phase 1 — Ingest & Visualize

Reads the 9 raw Olist CSVs with Spark and writes each one out as Parquet
to MinIO (S3-compatible object storage), one folder per table under the
`olist-data` bucket. No business transformations here on purpose — Phase 1
is ingest-only ("No advanced transformations are required for this phase").

Run (with MinIO already up on localhost:9000, bucket `olist-data` created):

    .venv/bin/python processing/analysis.py
"""
from pathlib import Path

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parent.parent
RAW = ROOT / "data" / "raw"

MINIO_ENDPOINT = "http://localhost:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"
BUCKET = "olist-data"

TABLES = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "payments": "olist_order_payments_dataset.csv",
    "reviews": "olist_order_reviews_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "products": "olist_products_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
    "geolocation": "olist_geolocation_dataset.csv",
}


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("olist-ingest-to-minio")
        .master("local[*]")
        .config(
            "spark.jars.packages",
            "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262",
        )
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )


def main() -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    print("Row counts written to MinIO (s3a://olist-data/<table>/):")
    for table, filename in TABLES.items():
        df = spark.read.csv(
            str(RAW / filename), header=True, inferSchema=True, multiLine=True, escape='"'
        )
        out_path = f"s3a://{BUCKET}/{table}/"
        df.write.mode("overwrite").parquet(out_path)
        print(f"  {table:<22} {df.count():>8} rows -> {out_path}")

    spark.stop()


if __name__ == "__main__":
    main()
