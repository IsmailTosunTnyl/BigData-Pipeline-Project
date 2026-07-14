"""Spark Structured Streaming: Kafka'daki olay akışını canlı agregasyonlara çevirir.

Kafka `olist_orders` topic'inden JSON olayları okur ve iki canlı görünümü
her mikro-batch'te Parquet snapshot olarak günceller:

  data/lake/streaming/timeline.parquet  — 30 sn'lik pencerelerde gelir & olay sayısı
  data/lake/streaming/by_state.parquet  — eyalet bazında kümülatif gelir
  data/lake/streaming/by_category.parquet — kategori bazında kümülatif gelir

Arayüzün Canlı Akış sekmesi bu dosyaları birkaç saniyede bir okur.

Kullanım:
  JAVA_HOME=/opt/homebrew/opt/openjdk@17 python streaming/stream_job.py
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from pipeline.config import LAKE_DIR

STREAM_DIR = LAKE_DIR / "streaming"
CHECKPOINT_DIR = STREAM_DIR / "_checkpoints"
TOPIC = "olist_orders"
BOOTSTRAP = "localhost:9092"
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.2"


def build_spark():
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.appName("olist-stream")
        .config("spark.jars.packages", KAFKA_PACKAGE)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def snapshot_writer(name: str):
    """Her mikro-batch'te agregasyonun tam halini atomik snapshot olarak yazar."""
    out = STREAM_DIR / f"{name}.parquet"
    tmp = STREAM_DIR / f"_{name}_tmp.parquet"

    def write(batch_df, batch_id):
        pdf = batch_df.toPandas()
        if pdf.empty:
            return
        tmp_path, out_path = str(tmp), str(out)
        pdf.to_parquet(tmp_path, index=False)
        Path(tmp_path).replace(out_path)   # atomik: okuyucu asla yarım dosya görmez

    return write


def main() -> None:
    from pyspark.sql import functions as F
    from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

    STREAM_DIR.mkdir(parents=True, exist_ok=True)
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    schema = StructType([
        StructField("order_id", StringType()),
        StructField("order_item_id", IntegerType()),
        StructField("state", StringType()),
        StructField("category", StringType()),
        StructField("price", DoubleType()),
        StructField("freight_value", DoubleType()),
        StructField("gross_revenue", DoubleType()),
        StructField("event_ts", StringType()),
    ])

    events = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "latest")
        .load()
        .select(F.from_json(F.col("value").cast("string"), schema).alias("e"))
        .select("e.*")
        .withColumn("event_time", F.to_timestamp("event_ts"))
    )

    timeline = (
        events.groupBy(F.window("event_time", "30 seconds").alias("w"))
        .agg(
            F.sum("gross_revenue").alias("revenue"),
            F.count("*").alias("events"),
        )
        .select(F.col("w.start").alias("window_start"), "revenue", "events")
    )

    by_state = events.groupBy("state").agg(
        F.sum("gross_revenue").alias("revenue"),
        F.count("*").alias("events"),
    )

    by_category = events.groupBy("category").agg(
        F.sum("gross_revenue").alias("revenue"),
        F.count("*").alias("events"),
    )

    queries = []
    for name, df in [("timeline", timeline), ("by_state", by_state), ("by_category", by_category)]:
        q = (
            df.writeStream.outputMode("complete")
            .foreachBatch(snapshot_writer(name))
            .option("checkpointLocation", str(CHECKPOINT_DIR / name))
            .trigger(processingTime="5 seconds")
            .start()
        )
        queries.append(q)

    print(f"🔴 Streaming başladı: {TOPIC} -> {STREAM_DIR}")
    for q in queries:
        q.awaitTermination()


if __name__ == "__main__":
    main()
