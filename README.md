# Olist Big Data Pipeline

📄 **[Rapor (PDF) — Olist Big Data Pipeline](reports/screenshots/Olist-Big-Data-Pipeline-Rapor.pdf)**

📊 **[Sunum (PDF) — Olist Big Data Pipeline](reports/screenshots/Olist-Big-Data-Pipeline-Sunum.pdf)**

End-to-end big data pipeline on the [Olist Brazilian E-Commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
(~100k orders, 9 CSV tables). Apache Spark builds a layered data lake
(raw → cleaned → star) on HDFS or MinIO, the star schema is served to
Apache Superset through the Spark Thrift Server, and the whole flow runs
daily under Airflow with an optional dbt layer for the gold models.

## Architecture

```
                       Airflow @8090  (schedule: @daily)
     spark_ingest_and_transform >> register_tables >> verify_star_layer >> dbt_run
──────────────────────────────────────┬─────────────────────────────────────────
                                      │ orchestrates
 9 CSVs ──> Spark 3.3 (pipeline.py) ──> /olist/raw ──> /olist/cleaned ──> /olist/star
 (data/)                                 (Bronze)        (Silver)           (Gold)
                                      │
                     HDFS  ◄── --storage hdfs|minio ──►  MinIO (s3a://)
                                      │
                        Spark Thrift Server :10000  (SQL catalog)
                            │                          │
               Superset :8088 (dashboard)    dbt (gold_* models + tests)
```

## Business Questions

Seven questions answered by the star schema (SQL in [visualization/queries.sql](visualization/queries.sql)):

| # | Question | Tables used |
|---|----------|-------------|
| 1 | Monthly revenue | fact_order_items + dim_date |
| 2 | Revenue by product category | fact_order_items + dim_product |
| 3 | Top 10 sellers | fact_order_items + dim_seller |
| 4 | Sales by customer state | fact_order_items + dim_customer |
| 5 | Avg delivery time by state | fact_order_items + dim_customer |
| 6 | Payment method trends | fact_payments + dim_date |
| 7 | Avg review score by category | fact_reviews + fact_order_items + dim_product |

## Data Cleaning

Applied in the CLEANED layer, every decision logged with row counts
(full table: [reports/cleaning_summary.md](reports/cleaning_summary.md)):

- **geolocation:** 1,000,163 → 19,015 rows — one row per zip prefix (modal city/state, mean coordinates)
- **order_reviews:** 814 duplicate `review_id`s dropped (kept most recent answer)
- **critical nulls:** 0 rows affected across all 9 tables (checked, dataset is clean)
- **delivered-before-purchase:** 0 rows affected (consistency check in place)

## Storage Backends

`pipeline.py --storage hdfs|minio` selects where all three layers are written:
`hdfs://namenode:9000/olist` or `s3a://olist-data/olist` (MinIO, S3-compatible).
The transformation code is identical — only the filesystem URI and the s3a
client configuration change (hadoop-aws matched to the container's Hadoop 3.3.2).

## Orchestration & dbt

The Airflow DAG (`olist_pipeline`, LocalExecutor, daily) runs the Spark job,
registers the star tables in the Thrift Server catalog, verifies that no star
table is empty, and finally runs an optional non-blocking dbt step. dbt
maps the layers to a medallion structure (bronze=raw, silver=cleaned,
gold=star) and rebuilds two star tables plus a monthly-revenue mart with
schema tests, as a proof of concept. Design decisions and their trade-offs:
[reports/airflow_notes.md](reports/airflow_notes.md) ·
[reports/dbt_notes.md](reports/dbt_notes.md)

## Experiments

Port mappings, volume mounts, `spark.sql.warehouse.dir` (managed vs external
tables) and amd64-under-Rosetta notes: [reports/experiments.md](reports/experiments.md)

## Project Structure

```
.
├── data/                          # 9 Olist CSV'si buraya (git'e girmez, .gitkeep hariç)
├── docker/                        # Tüm servislerin Docker Compose + Dockerfile'ları
│   ├── docker-compose-hdfs.yml    # HDFS: namenode + datanode
│   ├── docker-compose-spark.yml   # Spark master + worker + Thrift Server
│   ├── docker-compose-superset.yml# Superset + Postgres + Redis
│   ├── docker-compose-minio.yml   # MinIO (opsiyonel s3a backend)
│   ├── docker-compose-airflow.yml # Airflow (LocalExecutor) + Postgres
│   ├── Dockerfile.airflow         # Airflow imajı + docker CLI (docker exec köprüsü)
│   ├── Dockerfile.dbt             # Kullan-at dbt-spark runner imajı
│   └── Dockerfile.superset        # Superset + PyHive (Thrift bağlantısı)
├── processing/
│   ├── pipeline.py                # Ana pipeline: RAW→CLEANED→STAR, --storage hdfs|minio
│   └── warehouse_experiment.py    # warehouse.dir deneyi (managed vs external tablo)
├── visualization/
│   ├── register_tables.py         # Star + medallion tablolarını Thrift kataloğuna kaydeder
│   └── queries.sql                # 7 iş sorusunun SQL'i (Superset için)
├── dags/
│   └── olist_pipeline_dag.py      # Airflow DAG: ingest → register → verify → dbt
├── dbt_project/                   # dbt PoC (medallion: bronze/silver/gold)
│   ├── dbt_project.yml            # Proje + materialization ayarları
│   ├── profiles.yml               # Thrift Server bağlantı profili
│   └── models/
│       ├── sources.yml            # bronze(raw) + silver(cleaned) kaynak tanımları
│       ├── gold/                  # gold_dim_customer, gold_fact_order_items + testler
│       └── marts/                 # mart_monthly_revenue (aylık ciro view'ı)
├── scripts/
│   └── setup_network.sh           # Ortak bigdata-net Docker network'ünü kurar
└── reports/                       # Rapor, deney notları, temizlik özeti, screenshot'lar
    ├── REPORT.md                  # Teslim raporu
    ├── cleaning_summary.md        # Pipeline'ın ürettiği temizlik özet tablosu
    ├── airflow_notes.md           # Airflow tasarım/operator notları (STUDY 1-2)
    ├── dbt_notes.md               # dbt / ETL-ELT / medallion notları (STUDY 3)
    ├── experiments.md             # Port, volume, warehouse, Rosetta deneyleri
    └── screenshots/               # Proje görselleri ile teslim dosyaları
        ├── Olist-Big-Data-Pipeline-Rapor.pdf
        └── Olist-Big-Data-Pipeline-Sunum.pdf
```

## How to Run

```bash
# 1. Shared network + stacks
bash scripts/setup_network.sh
docker compose -f docker/docker-compose-hdfs.yml up -d
docker compose -f docker/docker-compose-spark.yml up -d
docker compose -f docker/docker-compose-superset.yml up -d
docker compose -f docker/docker-compose-minio.yml up -d        # optional (s3a backend)
docker compose -f docker/docker-compose-airflow.yml up -d --build
docker build -t olist-dbt:latest -f docker/Dockerfile.dbt docker  # once, dbt runner

# 2. Download the Kaggle dataset (9 CSVs) into data/

# 3. Trigger the DAG: http://localhost:8090 → olist_pipeline  (or wait for @daily)

# — or run the steps manually —
docker exec spark-master /spark/bin/spark-submit --master spark://spark-master:7077 \
  --packages org.apache.hadoop:hadoop-aws:3.3.2 /app/processing/pipeline.py --storage hdfs
python3 visualization/register_tables.py
docker run --rm --network bigdata-net -e DBT_THRIFT_HOST=spark-thriftserver \
  -v "$PWD/dbt_project:/usr/app" olist-dbt:latest build --profiles-dir .
```

| Service | URL | Login |
|---------|-----|-------|
| Airflow | http://localhost:8090 | admin / admin |
| Superset | http://localhost:8088 | admin / admin |
| HDFS NameNode | http://localhost:9870 | — |
| Spark Master | http://localhost:8080 | — |
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin |

Superset connects through the Thrift Server: `hive://hive@spark-thriftserver:10000/default`

## Screenshots

| | |
|---|---|
| ![Superset dashboard](reports/screenshots/06-dashboard-1.png) | ![Airflow DAG](reports/screenshots/14-airflow-dbt-graph.png) |
| ![MinIO bucket](reports/screenshots/07-minio-buckett.png) | ![Warehouse dir experiment](reports/screenshots/08-warehouse-dir-deneyi.png) |

More in [reports/screenshots/](reports/screenshots/)
