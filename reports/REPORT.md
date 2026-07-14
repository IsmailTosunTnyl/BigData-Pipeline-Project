# Olist Big Data Pipeline — Teslim Raporu

**Dataset:** Olist Brazilian E-Commerce (~100k sipariş, 9 CSV tablo) · **Tarih:** 13.07.2026

## Mimari Özeti

Spark, 9 CSV'yi katmanlı bir data lake'e işler (RAW → CLEANED → STAR;
medallion karşılığı Bronze/Silver/Gold) ve `--storage` parametresiyle HDFS'e
ya da MinIO'ya (s3a) yazar. Yıldız şeması (4 dimension + 3 fact) Spark Thrift
Server üzerinden Superset dashboard'una servis edilir. Zincirin tamamı
Airflow'da günlük DAG olarak koşar; sonda opsiyonel bir dbt adımı gold
modellerini kurup şema testlerini çalıştırır.

## Pipeline — Ingest, Temizlik, Görselleştirme

- 9 CSV açık şemalarla okunur, olduğu gibi Parquet'e çevrilir (RAW).
- Temizlik kararları satır sayılarıyla loglanır (CLEANED):
  **geolocation 1.000.163 → 19.015** (zip prefix başına tek satır),
  **814 duplicate review_id**, kritik null **0**, teslim<satın alma
  tutarsızlığı **0** (kontroller mevcut, veri temiz çıktı).
  Tam tablo: `cleaning_summary.md`.
- STAR katmanı: `fact_order_items` (year/month partitionlı), `fact_payments`,
  `fact_reviews` + `dim_customer/seller/product/date`; tümü `saveAsTable`
  ile katalogda. 7 iş sorusu `visualization/queries.sql`'de; dashboard
  Superset'te 7 chart + 2 KPI olarak kuruldu (Şekil 1).

## Orkestrasyon — Airflow

STUDY 1-2 sorularının cevapları bu bölümdedir. **DAG:**
`spark_ingest_and_transform >> register_tables >> verify_star_layer
>> dbt_run` (`@daily`, `catchup=False`; Şekil 2).

- **Operator seçimi:** BashOperator + `docker exec` (docker.sock mount).
  SparkSubmitOperator reddedildi (Airflow'a Java+PySpark kurup driver yapmak
  gerekirdi), DockerOperator reddedildi (yeni container yaratır; iş, doğru
  mount ve konfige sahip *mevcut* Spark container'ında koşmalı). Airflow yalnız
  orkestratör: "ne zaman / hangi sırayla / başarılı mı" bilir, "nasıl" bilgisi
  Spark container'ında kalır.
- **Sınırlar:** docker.sock root-eşdeğeri yetkidir (POC'de kabul edilebilir,
  üretimde socket proxy / K8s operator); DAG container adlarına bağlıdır
  (compose'da `container_name` sabit); executor logları Spark UI'da kalır.
- **Kaynak konfigürasyonu:** LocalExecutor + tek container'da
  webserver+scheduler + küçük Postgres metadata DB; `parallelism=4`,
  webserver `workers=2`. Ağır iş Spark cluster'ında — Airflow task'ı sadece
  `docker exec`'in dönmesini bekler.
- **Orkestrasyon değerini kanıtladı:** `register_tables` task'ı, iki gündür
  sessizce kapalı olan Thrift Server'ı (OOM-killed, restart policy yoktu)
  ilk koşuda yüzeye çıkardı. Çözümler: `restart: unless-stopped`, task'a
  bekleme döngüsü, Derby kataloğunun named volume'a taşınması.
  `verify_star_layer` her koşuda 7 tablonun boş olmadığını Superset'in
  kullandığı arayüzden (Thrift) doğrular.

## Dönüşüm Katmanı — dbt (PoC)

dbt (STUDY 3'ün konusu), dönüşümleri SQL SELECT olarak ifade eden bir
**ELT** aracıdır: veri
zaten depodadır (HDFS), dönüşümü depo motorunda (Thrift Server) çalıştırır;
`pipeline.py` ise klasik **ETL**'dir (Spark'ta dönüştürüp yazar). Medallion
eşlemesi: bronze=raw, silver=cleaned, gold=star — bronze/silver mevcut
Parquet'lere source olarak bağlandı, dbt yalnız silver→gold kurar (PoC
kapsamı). Modeller: `gold_dim_customer`, `gold_fact_order_items`, aylık ciro
mart'ı; 3 şema testi (unique/not_null) — `dbt build` = 6/6 PASS. dbt task'ı
DAG'da bilinçli olarak non-blocking'dir: deneysel katman düşse bile
doğrulanmış star şeması etkilenmez.

## Deneyler

Port eşlemesi (MinIO 9002→9000), volume mount envanteri, warehouse dir
(managed vs external tablo farkı, Şekil 4) ve Apple Silicon/Rosetta notu:
`experiments.md`.

## Görseller

- **Şekil 1:** Superset dashboard — `screenshots/06-dashboard-1.png`
- **Şekil 2:** Airflow DAG, 4 task yeşil — `screenshots/14-airflow-dbt-graph.png`
- **Şekil 3:** MinIO bucket (s3a çıktısı) — `screenshots/07-minio-buckett.png`
- **Şekil 4:** Warehouse dir deneyi — `screenshots/08-warehouse-dir-deneyi.png`
- Tamamı: `reports/screenshots/`

---

**Repo:** https://github.com/Bashkann/BigData-Pipeline-Project
