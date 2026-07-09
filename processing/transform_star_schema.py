from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Olist_Phase2_StarSchema_Extended") \
    .master("local[*]") \
    .getOrCreate()

HDFS_RAW_PATH = "hdfs://namenode:9000/olist/raw/"
HDFS_TARGET_PATH = "hdfs://namenode:9000/olist/star_schema/"

df_customers = spark.read.parquet(HDFS_RAW_PATH + "olist_customers_dataset")
df_products = spark.read.parquet(HDFS_RAW_PATH + "olist_products_dataset")
df_sellers = spark.read.parquet(HDFS_RAW_PATH + "olist_sellers_dataset")
df_orders = spark.read.parquet(HDFS_RAW_PATH + "olist_orders_dataset")
df_items = spark.read.parquet(HDFS_RAW_PATH + "olist_order_items_dataset")
df_payments = spark.read.parquet(HDFS_RAW_PATH + "olist_order_payments_dataset")
df_reviews = spark.read.parquet(HDFS_RAW_PATH + "olist_order_reviews_dataset")

dim_customers = df_customers.select(
    "customer_id", "customer_unique_id", "customer_zip_code_prefix", "customer_city", "customer_state"
)
dim_products = df_products.select(
    "product_id", "product_category_name", "product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm"
)
dim_sellers = df_sellers.select(
    "seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"
)

fact_orders = df_orders.join(df_items, on="order_id", how="inner") \
    .join(df_payments, on="order_id", how="left") \
    .join(df_reviews, on="order_id", how="left") \
    .select(
        "order_id",
        "customer_id",
        "product_id",
        "seller_id",
        "order_status",
        "order_purchase_timestamp",
        "price",
        "freight_value",
        "payment_type",
        "payment_installments",
        "review_score"
    )

dim_customers.write.mode("overwrite").parquet(HDFS_TARGET_PATH + "dim_customers")
dim_products.write.mode("overwrite").parquet(HDFS_TARGET_PATH + "dim_products")
dim_sellers.write.mode("overwrite").parquet(HDFS_TARGET_PATH + "dim_sellers")
fact_orders.write.mode("overwrite").parquet(HDFS_TARGET_PATH + "fact_orders")

spark.stop()