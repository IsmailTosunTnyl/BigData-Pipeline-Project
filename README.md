# End-to-End Big Data & Analytics Pipeline (Olist Dataset)

Bu proje, Brezilya merkezli e-ticaret platformu Olist'in gerçek dünya verilerini kullanarak uçtan uca bir Büyük Veri (Big Data) boru hattı (pipeline) inşa etmeyi amaçlamaktadır.

## Proje Mimarisi ve Kullanılan Teknolojiler
* **Altyapı:** Docker & Docker Compose
* **Veri Depolama (Data Lake):** HDFS (Hadoop Distributed File System)
* **Veri İşleme (ETL/ELT):** Apache Spark (PySpark)
* **Veri Ambarı (Data Warehouse):** Apache Hive
* **Veri Dönüştürme:** dbt (Medallion Architecture)
* **Veri Görselleştirme:** Apache Superset

## Proje Aşamaları

### Faz 1: Data Ingestion (Veri Alma)
Olist ham CSV veri setleri, PySpark kullanılarak işlenmiş ve Hadoop dosya sistemine (HDFS) yüksek performanslı **Parquet** formatında kaydedilmiştir.

### Faz 2 & Faz 3: Data Warehousing & dbt Medallion Mimarisi
HDFS'teki Parquet verileri Apache Hive Metastore'a kaydedilmiştir. Ardından **dbt (Data Build Tool)** kullanılarak Medallion mimarisi kurulmuştur:
1. **Bronze Layer (`brz_sales`):** Hive'dan alınan ham verilerin mantıksal görünümü (View).
2. **Silver Layer (`slv_sales`):** Null değerlerin filtrelendiği, temizlenmiş veri katmanı.
3. **Gold Layer (`gld_sales_dashboard`):** Superset'te analiz edilmeye hazır nihai (iş tabanlı) veri katmanı.
*(Not: Hadoop write-lock darboğazlarını aşmak için dbt materialization stratejisi `view` olarak optimize edilmiştir.)*

### Faz 4: Veri Görselleştirme (Data Visualization)
Hive veritabanındaki Gold tablo, Apache Superset'e bağlanarak iş kararlarını destekleyecek interaktif bir Dashboard oluşturulmuştur.
*(Ekran görüntüleri `screenshots` klasöründe mevcuttur.)*
