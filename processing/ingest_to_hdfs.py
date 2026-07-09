from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Olist_Data_Ingestion") \
    .master("spark://spark-master:7077") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

base_input_path = "/app/data/raw"
base_output_path = "hdfs://namenode:9000/olist/raw"

csv_files = [
    "olist_orders_dataset.csv",
    "olist_order_items_dataset.csv",
    "olist_order_payments_dataset.csv",
    "olist_order_reviews_dataset.csv",
    "olist_customers_dataset.csv",
    "olist_sellers_dataset.csv",
    "olist_products_dataset.csv",
    "olist_geolocation_dataset.csv",
    "product_category_name_translation.csv"
]

for file_name in csv_files:
    input_file = f"{base_input_path}/{file_name}"
    folder_name = file_name.replace(".csv", "")
    output_folder = f"{base_output_path}/{folder_name}"
    
    try:
        df = spark.read.csv(input_file, header=True, inferSchema=True)
        df.write.parquet(output_folder, mode="overwrite")
        print(f"[BASARILI] {folder_name} aktarildi.")
    except Exception as e:
        print(f"[HATA] {file_name}: {e}")

spark.stop()