"""
Olist Brazilian E-Commerce — layered Spark pipeline.

Layers (each layer is a separate directory in HDFS):
  1. RAW      /olist/raw/      9 CSVs converted to Parquet as-is (typed schema,
                               no row is modified or dropped)
  2. CLEANED  /olist/cleaned/  deduplication, critical-null filtering and
                               consistency checks; every decision is logged
                               with affected row counts
  3. STAR     /olist/star/     star schema (4 dimensions + 3 facts), written as
                               Parquet AND registered in the metastore with
                               saveAsTable so they are queryable via SQL

Run inside the spark-master container:
  /spark/bin/spark-submit --master spark://spark-master:7077 \
      /app/processing/pipeline.py

Storage backend is selectable with --storage (default: hdfs). MinIO mode
writes to the same layer layout under s3a://olist-data/olist and needs the
hadoop-aws package matching the container's Hadoop version (3.3.2):
  /spark/bin/spark-submit --master spark://spark-master:7077 \
      --packages org.apache.hadoop:hadoop-aws:3.3.2 \
      /app/processing/pipeline.py --storage minio
"""

import argparse
import logging
import os

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

log = logging.getLogger("olist-pipeline")


def _schema(*fields):
    return StructType([StructField(name, dtype(), True) for name, dtype in fields])


# Zip code prefixes are codes, not quantities — kept as strings so possible
# leading zeros survive and joins across tables stay consistent.
SCHEMAS = {
    "customers": _schema(
        ("customer_id", StringType),
        ("customer_unique_id", StringType),
        ("customer_zip_code_prefix", StringType),
        ("customer_city", StringType),
        ("customer_state", StringType),
    ),
    "geolocation": _schema(
        ("geolocation_zip_code_prefix", StringType),
        ("geolocation_lat", DoubleType),
        ("geolocation_lng", DoubleType),
        ("geolocation_city", StringType),
        ("geolocation_state", StringType),
    ),
    "order_items": _schema(
        ("order_id", StringType),
        ("order_item_id", IntegerType),
        ("product_id", StringType),
        ("seller_id", StringType),
        ("shipping_limit_date", TimestampType),
        ("price", DoubleType),
        ("freight_value", DoubleType),
    ),
    "order_payments": _schema(
        ("order_id", StringType),
        ("payment_sequential", IntegerType),
        ("payment_type", StringType),
        ("payment_installments", IntegerType),
        ("payment_value", DoubleType),
    ),
    "order_reviews": _schema(
        ("review_id", StringType),
        ("order_id", StringType),
        ("review_score", IntegerType),
        ("review_comment_title", StringType),
        ("review_comment_message", StringType),
        ("review_creation_date", TimestampType),
        ("review_answer_timestamp", TimestampType),
    ),
    "orders": _schema(
        ("order_id", StringType),
        ("customer_id", StringType),
        ("order_status", StringType),
        ("order_purchase_timestamp", TimestampType),
        ("order_approved_at", TimestampType),
        ("order_delivered_carrier_date", TimestampType),
        ("order_delivered_customer_date", TimestampType),
        ("order_estimated_delivery_date", TimestampType),
    ),
    "products": _schema(
        ("product_id", StringType),
        ("product_category_name", StringType),
        ("product_name_lenght", IntegerType),
        ("product_description_lenght", IntegerType),
        ("product_photos_qty", IntegerType),
        ("product_weight_g", IntegerType),
        ("product_length_cm", IntegerType),
        ("product_height_cm", IntegerType),
        ("product_width_cm", IntegerType),
    ),
    "sellers": _schema(
        ("seller_id", StringType),
        ("seller_zip_code_prefix", StringType),
        ("seller_city", StringType),
        ("seller_state", StringType),
    ),
    "category_translation": _schema(
        ("product_category_name", StringType),
        ("product_category_name_english", StringType),
    ),
}

CSV_FILES = {
    "customers": "olist_customers_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews": "olist_order_reviews_dataset.csv",
    "orders": "olist_orders_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}

# Rows missing any of these columns are useless downstream (they are join keys
# or the measures the facts are built from).
CRITICAL_COLUMNS = {
    "customers": ["customer_id", "customer_unique_id"],
    "geolocation": ["geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng"],
    "order_items": ["order_id", "product_id", "seller_id", "price"],
    "order_payments": ["order_id", "payment_value"],
    "order_reviews": ["review_id", "order_id", "review_score"],
    "orders": ["order_id", "customer_id", "order_purchase_timestamp"],
    "products": ["product_id"],
    "sellers": ["seller_id"],
    "category_translation": ["product_category_name", "product_category_name_english"],
}


STORAGE_BASE_URIS = {
    "hdfs": "hdfs://namenode:9000/olist",
    "minio": "s3a://olist-data/olist",
}


def build_spark(warehouse_dir, metastore_db, storage):
    builder = (
        SparkSession.builder.appName("olist-layered-pipeline")
        # Where managed tables would live; our tables are external (option path)
        # but the metastore still wants a warehouse location.
        .config("spark.sql.warehouse.dir", warehouse_dir)
        # Embedded Derby metastore on the shared /app mount so the table
        # catalog survives container restarts.
        .config(
            "spark.hadoop.javax.jdo.option.ConnectionURL",
            f"jdbc:derby:;databaseName={metastore_db};create=true",
        )
        .enableHiveSupport()
    )
    if storage == "minio":
        # MinIO speaks the S3 protocol. The endpoint must be set explicitly
        # (no AWS DNS), and path-style access is required because buckets are
        # not resolvable as subdomains inside the docker network.
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
            .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
            .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        )
    return builder.getOrCreate()


def read_csvs(spark, data_dir):
    dfs = {}
    for name, filename in CSV_FILES.items():
        reader = (
            spark.read.option("header", "true")
            .schema(SCHEMAS[name])
        )
        if name == "order_reviews":
            # Review comments contain quoted, multi-line free text; without
            # these options Spark splits comment rows mid-field.
            reader = (
                reader.option("multiLine", "true")
                .option("quote", '"')
                .option("escape", '"')
            )
        dfs[name] = reader.csv(f"{data_dir}/{filename}")
    return dfs


def write_parquet(df, path, partition_cols=None):
    writer = df.write.mode("overwrite")
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    writer.parquet(path)
    log.info("wrote %s", path)


class CleaningSummary:
    """Collects one row per cleaning decision for the console + md report."""

    COLUMNS = ["Table", "Issue", "Decision", "Rows affected", "Rows before", "Rows after"]

    def __init__(self):
        self.rows = []

    def add(self, table, issue, decision, before, after):
        self.rows.append([table, issue, decision, before - after, before, after])
        log.info(
            "clean | %-20s | %-45s | affected=%d (%d -> %d)",
            table, issue, before - after, before, after,
        )

    def to_markdown(self):
        lines = [
            "# Data Cleaning Summary",
            "",
            "Generated automatically by `processing/pipeline.py` (CLEANED layer).",
            "",
            "| " + " | ".join(self.COLUMNS) + " |",
            "|" + "---|" * len(self.COLUMNS),
        ]
        for r in self.rows:
            lines.append("| " + " | ".join(str(c) for c in r) + " |")
        return "\n".join(lines) + "\n"

    def to_console(self):
        widths = [
            max(len(str(r[i])) for r in self.rows + [self.COLUMNS])
            for i in range(len(self.COLUMNS))
        ]
        def fmt(row):
            return "  ".join(str(c).ljust(w) for c, w in zip(row, widths))
        sep = "-" * (sum(widths) + 2 * (len(widths) - 1))
        return "\n".join([sep, fmt(self.COLUMNS), sep] + [fmt(r) for r in self.rows] + [sep])


def drop_critical_nulls(name, df, summary):
    cols = CRITICAL_COLUMNS[name]
    before = df.count()
    cleaned = df.dropna(subset=cols)
    summary.add(name, f"null in critical column(s) {cols}", "drop row", before, cleaned.count())
    return cleaned


def dedupe_geolocation(geo, summary):
    """~1M rows but only ~19k distinct zip prefixes: keep one row per prefix —
    the most frequent city/state for that prefix, with mean coordinates."""
    before = geo.count()
    per_city = geo.groupBy(
        "geolocation_zip_code_prefix", "geolocation_city", "geolocation_state"
    ).agg(
        F.count("*").alias("cnt"),
        F.avg("geolocation_lat").alias("geolocation_lat"),
        F.avg("geolocation_lng").alias("geolocation_lng"),
    )
    w = Window.partitionBy("geolocation_zip_code_prefix").orderBy(
        F.desc("cnt"), F.asc("geolocation_city")
    )
    deduped = (
        per_city.withColumn("rn", F.row_number().over(w))
        .filter(F.col("rn") == 1)
        .select(
            "geolocation_zip_code_prefix",
            "geolocation_lat",
            "geolocation_lng",
            "geolocation_city",
            "geolocation_state",
        )
    )
    after = deduped.count()
    summary.add(
        "geolocation",
        "duplicate rows per zip prefix",
        "1 row per prefix: modal city/state, mean lat/lng",
        before,
        after,
    )
    return deduped


def dedupe_reviews(reviews, summary):
    """Some review_ids appear multiple times; keep the most recent answer."""
    before = reviews.count()
    w = Window.partitionBy("review_id").orderBy(
        F.desc_nulls_last("review_answer_timestamp"),
        F.desc_nulls_last("review_creation_date"),
    )
    deduped = (
        reviews.withColumn("rn", F.row_number().over(w))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )
    summary.add(
        "order_reviews",
        "duplicate review_id",
        "keep most recent answer per review_id",
        before,
        deduped.count(),
    )
    return deduped


def drop_inconsistent_orders(orders, summary):
    """A delivery that happens before the purchase is physically impossible."""
    before = orders.count()
    bad = F.col("order_delivered_customer_date").isNotNull() & (
        F.col("order_delivered_customer_date") < F.col("order_purchase_timestamp")
    )
    cleaned = orders.filter(~bad)
    summary.add(
        "orders",
        "delivered before purchase",
        "drop row",
        before,
        cleaned.count(),
    )
    return cleaned


def clean_all(raw, summary):
    cleaned = {name: drop_critical_nulls(name, df, summary) for name, df in raw.items()}
    cleaned["geolocation"] = dedupe_geolocation(cleaned["geolocation"], summary)
    cleaned["order_reviews"] = dedupe_reviews(cleaned["order_reviews"], summary)
    cleaned["orders"] = drop_inconsistent_orders(cleaned["orders"], summary)
    return cleaned


def build_star(c):
    orders = c["orders"]

    dim_customer = c["customers"].select(
        "customer_id",
        F.col("customer_city").alias("city"),
        F.col("customer_state").alias("state"),
    )

    dim_seller = c["sellers"].select(
        "seller_id",
        F.col("seller_city").alias("city"),
        F.col("seller_state").alias("state"),
    )

    # English category via the translation table; categories without a
    # translation keep their original Portuguese name.
    dim_product = (
        c["products"]
        .join(c["category_translation"], "product_category_name", "left")
        .select(
            "product_id",
            F.col("product_category_name").alias("category_name"),
            F.coalesce(
                "product_category_name_english", "product_category_name"
            ).alias("category_name_english"),
        )
    )

    dim_date = (
        orders.select(F.to_date("order_purchase_timestamp").alias("date"))
        .distinct()
        .withColumn("year", F.year("date"))
        .withColumn("month", F.month("date"))
    )

    orders_slim = orders.select(
        "order_id",
        "customer_id",
        "order_purchase_timestamp",
        "order_delivered_customer_date",
    )

    # Grain: one row per order item.
    fact_order_items = c["order_items"].join(orders_slim, "order_id").select(
        "order_id",
        "order_item_id",
        "product_id",
        "seller_id",
        "customer_id",
        F.to_date("order_purchase_timestamp").alias("order_purchase_date"),
        "price",
        "freight_value",
        F.datediff(
            "order_delivered_customer_date", "order_purchase_timestamp"
        ).alias("delivery_days"),
        F.year("order_purchase_timestamp").alias("year"),
        F.month("order_purchase_timestamp").alias("month"),
    )

    # Grain: one row per payment record (an order can have several).
    fact_payments = (
        c["order_payments"]
        .join(orders.select("order_id", "order_purchase_timestamp"), "order_id")
        .select(
            "order_id",
            "payment_sequential",
            "payment_type",
            "payment_installments",
            "payment_value",
            F.to_date("order_purchase_timestamp").alias("order_purchase_date"),
            F.year("order_purchase_timestamp").alias("year"),
            F.month("order_purchase_timestamp").alias("month"),
        )
    )

    # Grain: one row per review.
    fact_reviews = c["order_reviews"].select(
        "review_id",
        "order_id",
        "review_score",
        F.to_date("review_creation_date").alias("review_date"),
    )

    return {
        "dim_customer": dim_customer,
        "dim_seller": dim_seller,
        "dim_product": dim_product,
        "dim_date": dim_date,
        "fact_order_items": fact_order_items,
        "fact_payments": fact_payments,
        "fact_reviews": fact_reviews,
    }


def save_star_table(spark, df, name, base, partition_cols=None):
    """Write Parquet under /olist/star/<name> and register the same files as
    an external table in the metastore (single copy of the data)."""
    path = f"{base}/star/{name}"
    # The catalog may still point this table at the other storage backend
    # (e.g. s3a:// after a --storage minio run); overwriting would then need
    # that backend's filesystem jars. Tables are external, so dropping first
    # is metadata-only and re-points the name to the current backend.
    spark.sql(f"DROP TABLE IF EXISTS {name}")
    writer = df.write.mode("overwrite").format("parquet").option("path", path)
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    writer.saveAsTable(name)
    log.info("wrote %s and registered table '%s'", path, name)


def main():
    parser = argparse.ArgumentParser(description="Olist layered pipeline")
    parser.add_argument("--storage", choices=["hdfs", "minio"], default="hdfs")
    parser.add_argument("--data-dir", default="file:///app/data")
    parser.add_argument("--base-uri", default=None,
                        help="storage root; defaults per --storage backend")
    parser.add_argument("--report", default="/app/reports/cleaning_summary.md")
    parser.add_argument("--warehouse-dir", default="hdfs://namenode:9000/olist/warehouse")
    parser.add_argument("--metastore-db", default="/app/metastore_db")
    args = parser.parse_args()
    if args.base_uri is None:
        args.base_uri = STORAGE_BASE_URIS[args.storage]

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    spark = build_spark(args.warehouse_dir, args.metastore_db, args.storage)
    spark.sparkContext.setLogLevel("WARN")
    summary = CleaningSummary()

    # ---- Layer 1: RAW ------------------------------------------------------
    log.info("=== RAW layer -> %s/raw/", args.base_uri)
    raw = read_csvs(spark, args.data_dir)
    for name, df in raw.items():
        write_parquet(df, f"{args.base_uri}/raw/{name}")

    # ---- Layer 2: CLEANED --------------------------------------------------
    log.info("=== CLEANED layer -> %s/cleaned/", args.base_uri)
    cleaned = clean_all(raw, summary)
    for name, df in cleaned.items():
        write_parquet(df, f"{args.base_uri}/cleaned/{name}")

    # ---- Layer 3: STAR -----------------------------------------------------
    log.info("=== STAR layer -> %s/star/", args.base_uri)
    star = build_star(cleaned)
    for name, df in star.items():
        partition_cols = ["year", "month"] if name == "fact_order_items" else None
        save_star_table(spark, df, name, args.base_uri, partition_cols)

    log.info("registered tables: %s", [t.name for t in spark.catalog.listTables()])

    # ---- Cleaning report ---------------------------------------------------
    print("\nCLEANING SUMMARY")
    print(summary.to_console())
    os.makedirs(os.path.dirname(args.report), exist_ok=True)
    with open(args.report, "w") as fh:
        fh.write(summary.to_markdown())
    log.info("cleaning report written to %s", args.report)

    spark.stop()


if __name__ == "__main__":
    main()
