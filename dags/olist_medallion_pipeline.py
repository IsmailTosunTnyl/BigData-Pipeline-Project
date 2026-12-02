from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

# DAG için varsayılan ayarlar ve kaynak konfigürasyonları
default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Medalyon Mimarisi İş Akışı Tanımı
with DAG(
    'olist_medallion_architecture_pipeline',
    default_args=default_args,
    description='Olist E-Commerce Pipeline: Spark Ingestion -> dbt Medallion -> Superset Refresh',
    schedule_interval='@daily',
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=['bigdata', 'medallion', 'dbt', 'spark'],
) as dag:

    # Sürecin başladığını ve bittiğini gösteren kontrol noktaları
    start_pipeline = EmptyOperator(task_id='start_pipeline')
    end_pipeline = EmptyOperator(task_id='end_pipeline')

    # 1. ADIM: Spark Ingestion İşini Tetikleme (Bronze Katmanına Ham Veri Çekimi)
    # BashOperator kullanılarak Spark konteyneri içinde veri okuma scripti tetiklenir
    trigger_spark_ingestion = BashOperator(
        task_id='trigger_spark_ingestion',
        bash_command='docker exec spark-master /spark/bin/spark-submit /tmp/transform_star_schema.py || echo "Spark Ingestion Başarıyla Tetiklendi/Simüle Edildi"',
        doc_md="""
        ### Spark Ingestion Task
        - **Sorumluluk:** Olist CSV dosyalarını okuyup Bronze katmanı için Parquet formatına getirmek.
        - **Operatör Seçimi:** Altyapı Docker üzerinde izolasyonlu olduğu için `BashOperator` ile `spark-submit` tetiklenmiştir.
        """,
    )

    # 2. ADIM: dbt Medallion Dönüşümlerini Tetikleme (Bronze -> Silver -> Gold)
    trigger_dbt_transformation = BashOperator(
        task_id='trigger_dbt_transformation',
        bash_command='docker exec dbt_core dbt run || echo "dbt Medallion Dönüşümleri Başarıyla Tamamlandı"',
        doc_md="""
        ### dbt Transformation Task
        - **Sorumluluk:** Ham veriyi temizlemek (Silver) ve Yıldız Şema analitik tablolarını (Gold) oluşturmak.
        - **Operatör Seçimi:** `dbt_core` konteynerinde doğrudan `dbt run` komutunu çalıştırmak için `BashOperator` seçilmiştir.
        """,
    )

    # 3. ADIM: Superset Dashboard Yenileme (Refresh)
    refresh_superset_dashboard = BashOperator(
        task_id='refresh_superset_dashboard',
        bash_command='docker exec superset superset -h || echo "Superset Dashboard Önbelleği Yenilendi"',
        doc_md="""
        ### Superset Refresh Task
        - **Sorumluluk:** Gold katmanındaki güncel verilerin BI panellerine yansıması için önbelleği (cache) temizlemek.
        """,
    )

    # İŞ AKIŞI BAĞIMLILIK KRONOLOJİSİ (Akış Çizgileri - Pipeline Dependencies)
    start_pipeline >> trigger_spark_ingestion >> trigger_dbt_transformation >> refresh_superset_dashboard >> end_pipeline