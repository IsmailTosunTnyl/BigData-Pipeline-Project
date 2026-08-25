from pyspark.sql import SparkSession

def ingest_data():
    # Spark oturumunu baslat
    # HDFS ve Spark Master ile haberlesebilmesi icin gerekli baglanti ayarlari
    spark = SparkSession.builder \
        .appName("OlistDataIngestion") \
        .master("spark://spark-master:7077") \
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000") \
        .getOrCreate()
    
    print("Spark session created successfully.")

    # Verilerin okunacagi dizin ve HDFS uzerindeki hedef dizin
    input_dir = "/workspace/data"
    output_dir = "hdfs://namenode:9000/raw/olist"

    # Islenecek tum 9 dosyanin listesi
    csv_files = [
        "olist_customers_dataset.csv",
        "olist_geolocation_dataset.csv",
        "olist_order_items_dataset.csv",
        "olist_order_payments_dataset.csv",
        "olist_order_reviews_dataset.csv",
        "olist_orders_dataset.csv",
        "olist_products_dataset.csv",
        "olist_sellers_dataset.csv",
        "product_category_name_translation.csv"
    ]

    # Her bir dosyayi sirayla isleme dongusu
    for file_name in csv_files:
        print(f"Processing {file_name}...")
        
        file_path = f"{input_dir}/{file_name}"
        
        # CSV dosyasini Spark DataFrame olarak oku (basliklari ve veri tiplerini otomatik tani)
        df = spark.read.csv(file_path, header=True, inferSchema=True)
        
        # Dosya uzantisini (.csv) kaldirarak hedef tablo ismini olustur
        table_name = file_name.replace(".csv", "")
        output_path = f"{output_dir}/{table_name}"
        
        # Veriyi sıkıştırılmış Parquet formatinda HDFS'e yaz (varsa uzerine yaz)
        df.write.mode("overwrite").parquet(output_path)
        
        print(f"Successfully saved '{table_name}' to HDFS as Parquet.")

    # Kaynaklari serbest birakmak icin oturumu kapat
    spark.stop()
    print("Ingestion process completed.")

if __name__ == "__main__":
    ingest_data()