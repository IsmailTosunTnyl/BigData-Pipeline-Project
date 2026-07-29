"""
Phase 1 -- Ingest Olist CSVs into HDFS as Parquet.

Reads the 9 raw Olist CSV files, cleans them, and writes each table out as
Parquet on HDFS. Two distinct data-quality issues are handled here:

1. Full-row duplicates -- removed with dropDuplicates() on every table.

2. Malformed rows in order_reviews -- review_comment_title/message are
   free-text Portuguese fields that can contain embedded newlines. Without
   multiLine=True, Spark's CSV reader treats an embedded newline as the
   start of a new record, shifting that row's columns (e.g. review_score
   ends up holding a date or a comment fragment instead of 1-5). We read
   with multiLine=True + explicit quote/escape handling so these records
   parse correctly, then filter out any row that still doesn't have a
   valid 1-5 review_score (a safety net for anything multiLine doesn't
   catch). diagnose_order_reviews() prints a before/after count so the
   fix is measurable, not just assumed.

Run inside the dev container (it has PySpark installed and sits on
the same Docker network as the Spark cluster and HDFS):

    docker exec -it olist-dev python processing/analysis.py
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# Explicit "file://" scheme: CSVs live on local disk (mounted into every
# container at /app), while the output below is explicitly on HDFS.
# We deliberately do NOT set spark.hadoop.fs.defaultFS -- doing so would make
# Spark resolve these *relative* read paths against HDFS instead of local disk.
RAW_DIR = "file:///app/data/raw"
HDFS_OUTPUT_DIR = "hdfs://namenode:9000/olist/parquet"

TABLES = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews": "olist_order_reviews_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "products": "olist_products_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}


def build_spark():
    return (
        SparkSession.builder
        .appName("olist-ingest")
        .master("spark://spark-master:7077")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def read_csv(spark, path, multiline):
    return (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .option("multiLine", multiline)
        .option("quote", '"')
        .option("escape", '"')
        .csv(path)
    )


def diagnose_order_reviews(spark, path):
    """Show the measurable impact of multiLine parsing on order_reviews."""
    naive_bad = (
        read_csv(spark, path, multiline=False)
        .filter(~col("review_score").between(1, 5))
        .count()
    )
    fixed_bad = (
        read_csv(spark, path, multiline=True)
        .filter(~col("review_score").between(1, 5))
        .count()
    )

    print("order_reviews multiLine parsing check:")
    print(f"  without multiLine=True: {naive_bad} rows with invalid review_score")
    print(f"  with multiLine=True:    {fixed_bad} rows with invalid review_score\n")


def ingest_table(spark, table_name, csv_filename):
    """Read one CSV, clean it, write Parquet to HDFS."""
    path = f"{RAW_DIR}/{csv_filename}"
    df = read_csv(spark, path, multiline=True)
    total_rows = df.count()

    invalid_removed = 0
    if table_name == "order_reviews":
        clean_df = df.filter(col("review_score").between(1, 5))
        invalid_removed = total_rows - clean_df.count()
        df = clean_df

    pre_dedup_rows = total_rows - invalid_removed
    deduped = df.dropDuplicates()
    deduped_rows = deduped.count()
    duplicates_removed = pre_dedup_rows - deduped_rows

    out_path = f"{HDFS_OUTPUT_DIR}/{table_name}"
    deduped.write.mode("overwrite").parquet(out_path)

    print(
        f"{table_name:<22} rows={total_rows:>8}  "
        f"invalid_removed={invalid_removed:>6}  "
        f"duplicates_removed={duplicates_removed:>6}  -> {out_path}"
    )
    return total_rows, invalid_removed, duplicates_removed


def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    print(f"Connected to Spark master: {spark.sparkContext.master}")
    print(f"Writing Parquet output to: {HDFS_OUTPUT_DIR}\n")

    diagnose_order_reviews(spark, f"{RAW_DIR}/{TABLES['order_reviews']}")

    summary = []
    for table_name, csv_filename in TABLES.items():
        rows, invalid, dupes = ingest_table(spark, table_name, csv_filename)
        summary.append((table_name, rows, invalid, dupes))

    print("\nIngestion summary:")
    for table_name, rows, invalid, dupes in summary:
        print(
            f"  {table_name:<22} {rows:>8} rows, "
            f"{invalid:>6} invalid removed, {dupes:>6} duplicates removed"
        )

    spark.stop()


if __name__ == "__main__":
    main()
