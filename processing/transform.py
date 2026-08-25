from pyspark.sql import SparkSession

def run_etl_pipeline():
    # 1. Spark oturumunu baslat
    spark = SparkSession.builder \
        .appName("Olist_Star_Schema_ETL") \
        .master("spark://spark-master:7077") \
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000") \
        .getOrCreate()

    print("Spark Session initialized. Phase 2: ETL pipeline started...")

    raw_data_path = "hdfs://namenode:9000/raw/olist"
    warehouse_path = "hdfs://namenode:9000/warehouse/olist"

    # 2. HDFS'ten ham verileri okuma
    print("Extracting raw data from HDFS...")
    df_orders = spark.read.parquet(f"{raw_data_path}/olist_orders_dataset")
    df_items = spark.read.parquet(f"{raw_data_path}/olist_order_items_dataset")
    df_payments = spark.read.parquet(f"{raw_data_path}/olist_order_payments_dataset")
    df_customers = spark.read.parquet(f"{raw_data_path}/olist_customers_dataset")
    df_products = spark.read.parquet(f"{raw_data_path}/olist_products_dataset")
    df_translation = spark.read.parquet(f"{raw_data_path}/product_category_name_translation")
    df_sellers = spark.read.parquet(f"{raw_data_path}/olist_sellers_dataset")

    # 3. DIMENSION TABLOLARI
    print("Cleaning and building dimension tables...")
    dim_customers = df_customers.dropDuplicates(["customer_id"])
    dim_customers.write.mode("overwrite").parquet(f"{warehouse_path}/dim_customers")

    dim_sellers = df_sellers.dropDuplicates(["seller_id"])
    dim_sellers.write.mode("overwrite").parquet(f"{warehouse_path}/dim_sellers")

    dim_products = df_products.join(df_translation, on="product_category_name", how="left") \
        .drop("product_category_name") \
        .withColumnRenamed("product_category_name_english", "product_category_name") \
        .dropDuplicates(["product_id"])
    dim_products.write.mode("overwrite").parquet(f"{warehouse_path}/dim_products")

    # 4. FACT TABLOSU (Kategoriler ve Eyaletler buraya eklendi!)
    print("Joining tables to build Fact table with categories and states...")

    fact_sales_final = df_orders.join(df_items, on="order_id", how="inner") \
        .join(df_payments, on="order_id", how="left") \
        .join(df_customers, on="customer_id", how="left") \
        .join(df_products, on="product_id", how="left") \
        .join(df_translation, on="product_category_name", how="left") \
        .drop("product_category_name") \
        .withColumnRenamed("product_category_name_english", "product_category_name")

    fact_sales_clean = fact_sales_final.select(
        "order_id",
        "customer_id",
        "seller_id",
        "product_id",
        "order_status",
        "order_purchase_timestamp",
        "order_delivered_customer_date",
        "price",
        "freight_value",
        "payment_type",
        "payment_value",
        "customer_state",          # Eklendi
        "product_category_name"    # Eklendi
    ).dropna(subset=["order_id", "customer_id", "product_id"]) 

    # 5. WAREHOUSE'A YAZMA (YENI ISIMLE: fact_sales_final)
    print("Saving Fact table to warehouse...")
    fact_sales_clean.write.mode("overwrite").parquet(f"{warehouse_path}/fact_sales_final")

    print("Star Schema successfully saved to HDFS Warehouse!")
    spark.stop()

if __name__ == "__main__":
    run_etl_pipeline()