"""Phase 1 ingest: Olist CSV'lerini Apache Spark ile okuyup Parquet olarak yazar.

Kullanım:
    python processing/analysis.py                        # lokal: data/lake/bronze
    python processing/analysis.py --target s3a://olist-data/bronze   # MinIO
    python processing/analysis.py --target hdfs://namenode:9000/olist/bronze

Spark bulunamazsa (ör. Java 17 yoksa) pipeline/run_pipeline.py otomatik olarak
DuckDB tabanlı ingest'e düşer; bu dosya ödevin resmi Spark implementasyonudur.
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from pipeline.config import BRONZE_DIR, RAW_DIR, RAW_TABLES

MINIO_ENDPOINT = "http://localhost:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"


def build_spark(app_name: str = "olist-ingest", use_s3a: bool = False):
    from pyspark.sql import SparkSession

    builder = SparkSession.builder.appName(app_name).config(
        "spark.sql.session.timeZone", "UTC"
    )
    if use_s3a:
        # MinIO S3-uyumlu API üzerinden yazım için hadoop-aws + S3A ayarları.
        builder = (
            builder.config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.4.2")
            .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
            .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
            .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
            .config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
            )
        )
    return builder.getOrCreate()


def ingest(target: str) -> None:
    spark = build_spark(use_s3a=target.startswith("s3a://"))
    for csv_name, table in RAW_TABLES.items():
        src = RAW_DIR / csv_name
        df = (
            spark.read.option("header", True)
            .option("inferSchema", True)
            .option("multiLine", True)   # review yorumlarında satır sonları var
            .option("escape", '"')
            .csv(str(src))
        )
        dest = f"{target.rstrip('/')}/{table}"
        df.write.mode("overwrite").parquet(dest)
        print(f"  {table:<22} {df.count():>9,} satır -> {dest}")
    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--target",
        default=str(BRONZE_DIR),
        help="Parquet hedefi: lokal dizin, hdfs:// veya s3a:// (MinIO) yolu",
    )
    args = parser.parse_args()
    print(f"Spark ingest başlıyor -> {args.target}")
    ingest(args.target)
    print("✅ Ingest tamamlandı.")
