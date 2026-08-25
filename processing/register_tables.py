import os
from pyspark.sql import SparkSession

def register_tables_to_hive():
    print("Starting Hive registration from existing HDFS Parquet files...")
    
    # Faz 2'den aldigimiz dogru HDFS ve Spark Master ayarlari + Gercek Hive adresi
    spark = SparkSession.builder \
        .appName("Register_Olist_Hive_Tables") \
        .master("spark://spark-master:7077") \
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000") \
        .config("spark.sql.warehouse.dir", "hdfs://namenode:9000/user/hive/warehouse") \
        .config("hive.metastore.uris", "thrift://hive-metastore:9083") \
        .enableHiveSupport() \
        .getOrCreate()

    # Senin ingestion.py ile HDFS'e attigin ham verilerin gercek yolu
    raw_data_path = "hdfs://namenode:9000/raw/olist"

    datasets = [
        "olist_customers_dataset",
        "olist_order_items_dataset",
        "olist_order_payments_dataset",
        "olist_orders_dataset",
        "olist_products_dataset",
        "olist_sellers_dataset",
        "product_category_name_translation"
    ]

    for dataset in datasets:
        try:
            print(f"> Processing: {dataset}...")
            # HDFS'teki hazir ve hizli Parquet formatli verilerini okuyoruz
            df = spark.read.parquet(f"{raw_data_path}/{dataset}")
            
            # Gercek Hive Metastore'a tablo olarak kaydediyoruz
            df.write.mode("overwrite").saveAsTable(dataset)
            print(f"  [SUCCESS] {dataset} successfully registered to Hive.")
        except Exception as e:
            print(f"  [ERROR] {dataset} failed. Error: {str(e)}")

    spark.stop()

if __name__ == "__main__":
    register_tables_to_hive()