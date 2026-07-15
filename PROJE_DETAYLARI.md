# Olist Big Data Pipeline — Proje Detayları

Bu doküman projenin tamamının tek bir yerden okunabilir, kapsamlı referansıdır.
Kurulum komutları için [README.md](README.md), STUDY sorularının yazılı
cevapları için [reports/REPORT.md](reports/REPORT.md), sunum materyali için
[presentation/](presentation/) klasörüne bakın.

---

## 1. Proje Nedir

Huawei Big Data ödevi kapsamında, [Olist Brazilian E-Commerce](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
veri seti üzerine kurulmuş, ham CSV'den uçtan uca bir analitik platforma uzanan
veri mühendisliği projesi. Ödev 3 fazdan oluşuyor:

| Faz | Kapsam | Durum |
|---|---|---|
| 1 — Ingest & Visualize | Spark → Parquet → HDFS/MinIO → Superset | ✅ |
| 2 — Building Data Pipeline | Temizlik, ETL/ELT kararı, star schema, 7 iş sorusu | ✅ |
| 3 — Re-Construct The Pipeline | Airflow orkestrasyonu + dbt + medallion mimarisi | ✅ |

Zorunlu kapsamın ötesinde eklenenler: Kafka gerçek zamanlı akış simülasyonu,
yerel LLM destekli doğal dil sorgu + şikayet analizi, ML tabanlı teslimat
gecikmesi tahmini, bu modeli sunan bağımsız bir FastAPI mikroservisi, ve
GitHub Actions ile CI/CD.

---

## 2. Veri Seti

9 ham CSV tablosu, toplam **~1,45 milyon satır**, 2016–2018 arası ~100.000 sipariş.

| Tablo | Ham satır | Temizlik sonrası |
|---|---|---|
| orders | 99.441 | değişmedi (distinct kontrolü) |
| order_items | 112.650 | değişmedi |
| payments | 103.886 | değişmedi |
| reviews | 99.224 | **98.410** (aynı review_id'nin en güncel kaydı tutuldu) |
| customers | 99.441 | değişmedi |
| sellers | 3.095 | değişmedi |
| products | 32.951 | değişmedi |
| geolocation | 1.000.163 | **19.015** (zip_prefix bazında ortalama alındı) |
| category_translation | 71 | değişmedi |

---

## 3. Uçtan Uca Mimari

```
Olist CSV (9 tablo)
   │  Apache Spark (processing/analysis.py)
   ▼
BRONZE — ham verinin 1:1 Parquet kopyası → yerel disk VEYA MinIO (S3A)
   │  dbt staging modelleri (models/staging/*.sql)
   ▼
SILVER — de-duplication, tip düzeltme, kategori çevirisi (main_staging şeması)
   │  dbt marts modelleri (models/marts/*.sql)
   ▼
GOLD — star schema: 5 dimension + 4 fact (main_marts şeması)
   │  dbt marts/business modelleri
   ▼
BUSINESS — 7 iş sorusunun hazır cevabı (main_business şeması)
   │
   ├─→ Apache Superset (10 grafik, dashboard)
   ├─→ Streamlit (app/app.py, 7 sekme)
   ├─→ FastAPI (/predict — ML modeli aynı warehouse.duckdb'den beslenir)
   └─→ Apache Airflow (tüm zinciri otomatikleştirir)
```

**MinIO neden HDFS yerine seçildi:** NameNode+DataNode ikilisine kıyasla tek
container'la S3A protokolüyle çalışıyor, 8 GB RAM'lik geliştirme ortamında
çok daha hafif. README "HDFS veya MinIO" seçeneğini eşdeğer sunuyor.

**DuckDB neden ClickHouse/Spark ThriftServer yerine seçildi:** dbt-duckdb ile
sıfır-servis (embedded, ek container gerektirmez) çalışıyor; bu ölçekteki veri
için ayrı bir dağıtık OLAP motoru çalıştırmanın getirisi yok.

---

## 4. Star Schema

**Dimension'lar (5):** `dim_date`, `dim_customer`, `dim_seller`, `dim_product`, `dim_geo`
**Fact'ler (4), farklı grain'lerde:**

| Fact | Grain | Ölçüm |
|---|---|---|
| `fact_order_items` | sipariş kalemi | price, freight_value, gross_revenue |
| `fact_orders` | sipariş | delivery_days, estimated_days |
| `fact_payments` | ödeme | payment_value, payment_installments |
| `fact_reviews` | review | review_score |

**İş Sorusu → Tablo eşlemesi:**

| İş Sorusu | Fact | Dimension |
|---|---|---|
| Aylık gelir | fact_order_items | dim_date |
| Kategori bazlı gelir | fact_order_items | dim_product |
| En iyi satıcılar | fact_order_items | dim_seller |
| Eyalet bazlı satış | fact_order_items | dim_customer |
| Eyalet bazlı teslimat süresi | fact_orders | dim_customer |
| Ödeme yöntemi trendleri | fact_payments | dim_date |
| Kategori bazlı review skoru | fact_reviews (+fact_order_items bridge) | dim_product |

Son satırda `fact_reviews`'in `product_id`'ye doğrudan foreign key'i yok (review
sipariş seviyesinde tutuluyor), bu yüzden `fact_order_items` bir **bridge
tablo** olarak kullanılıyor (fact-to-fact join).

---

## 5. Teknoloji Yığını

| Katman | Araçlar |
|---|---|
| Ingest & Depolama | Apache Spark, MinIO (S3-compatible), Apache Kafka |
| Dönüşüm & Ambar | dbt (dbt-duckdb), DuckDB, Apache Airflow |
| Görselleştirme | Apache Superset, Streamlit, Plotly |
| Zeka & Otomasyon | Ollama (lokal LLM), scikit-learn, FastAPI, Docker, GitHub Actions CI |

**Python ortam izolasyonu:** dbt-core Python 3.14'ü desteklemediği
(`mashumaro`/`UnserializableField` hatası) için 3 ayrı venv kullanılıyor:
- `.venv` — Spark, Streamlit, FastAPI, ML modeli (ana uygulama)
- `.venv-dbt` — Python 3.11, dbt-core + dbt-duckdb
- `.venv-airflow` — Python 3.11, apache-airflow

---

## 6. dbt Projesi (`dbt_olist/`)

- **25 model**: 9 staging (silver) + 9 marts (gold) + 7 business
- **37 test**: unique / not_null / relationships
- Bronze kaynağı `sources.yml` üzerinden `read_parquet` ile external source
  olarak okunuyor; `dbt_project.yml`'deki `bronze_dir` göreceli yol
  (`../data/lake/bronze`), farklı bir ortamdan (CI gibi) çalıştırılması
  gerektiğinde `dbt run --vars '{bronze_dir: /yol}'` ile override ediliyor.
- Çıktı: `data/lake/warehouse.duckdb` (şemalar: `main_staging`, `main_marts`, `main_business`)
- Komutlar:
  ```bash
  cd dbt_olist && ../.venv-dbt/bin/dbt run --profiles-dir .
  ../.venv-dbt/bin/dbt test --profiles-dir .
  ../.venv-dbt/bin/dbt docs generate --profiles-dir .
  ```

---

## 7. Apache Airflow (`airflow/dags/olist_pipeline_dag.py`)

4 görevlik doğrusal DAG:

```
ingest_bronze (BashOperator, Spark)
   → dbt_run (BashOperator, 25 model)
   → dbt_test (BashOperator, 37 test)
   → refresh_dashboards (PythonOperator, meta yazar + Superset health-check)
```

- `dbt_run`/`dbt_test` kasıtlı ayrı görevler: build hatası ile veri kalite
  hatası farklı anlam taşır.
- `refresh_dashboards` neden `PythonOperator`: alt-süreç başlatmıyor, sadece
  JSON yazıp health-check yapıyor.
- Doğrulama: `airflow dags test olist_pipeline <TARİH>` ile scheduler'sız
  uçtan uca çalıştırıldı, 4/4 SUCCESS.

---

## 8. MinIO

- `docker/docker-compose-minio.yml`, console: http://localhost:9001 (minioadmin/minioadmin)
- Spark, `s3a://olist-data/bronze` hedefine `hadoop-aws:3.4.2` paketiyle yazıyor
  — bu sürüm Spark'ın bündle ettiği Hadoop istemcisiyle **birebir** eşleşmek
  zorunda (`processing/analysis.py --target s3a://olist-data/bronze`).
- Doğrulanan: 9 tablo, 18 nesne, 54 MB.

---

## 9. Apache Superset

- `docker/docker-compose-superset.yml`, http://localhost:8088 (admin/admin)
- `duckdb-engine` ile doğrudan `warehouse.duckdb`'ye bağlanıyor (Spark
  ThriftServer/Hive gerekmiyor), bağlantı `access_mode=read_only`.
- `scripts/setup_superset.py` — REST API ile database + dataset + chart +
  dashboard otomasyonu, **idempotent** (tekrar çalıştırılabilir).
- **10 grafik, 6 farklı görselleştirme türü** (dashboard: `/superset/dashboard/3/`):

| Grafik | Tür |
|---|---|
| KPI — Toplam Gelir / Sipariş / Ort. Review Skoru | büyük sayı (3 adet) |
| Aylık Gelir | çizgi |
| Kategori Bazlı Gelir | pasta |
| En İyi Satıcılar | tablo |
| Eyalet Bazlı Satış / Teslimat Süresi | dist_bar (2 adet) |
| Kategori Bazlı Review Skoru | dist_bar |
| Ödeme Yöntemi Trendleri | çizgi (ödeme tipine göre çoklu seri) |

### Karşılaşılan ve çözülen Superset hataları
1. `str(params).replace("'", '"')` ile JSON üretmek Python `True`/`False`
   değerlerini bozuyordu → `json.dumps()` kullanıldı.
2. Dashboard arama sorgusu çift tırnak kullanıyordu, Rison söz dizimi tek
   tırnak istiyor → düzeltildi, script artık idempotent.
3. `echarts_timeseries_*` viz ailesi dataset'te kayıtlı bir datetime kolonu
   (`main_dttm_col` + `is_dttm`) ve grafiğin kendi params'ında
   `granularity_sqla` zorunlu kılıyor — yoksa "Datetime column not
   provided" hatası. `year_month` gerçek zaman serisi olanlarda (Aylık
   Gelir, Ödeme Trendleri) bu şekilde işaretlendi; `state`/`category_en`
   gibi gerçekte kategorik olanlar `dist_bar`'a geçirildi.
4. `echarts_timeseries_area`, bu Superset kurulumunun **frontend eklenti
   kayıt defterinde yoktu** ("Item with key ... is not registered" hatası)
   — `/api/v1/chart/data` testi bu tür hataları yakalayamaz çünkü sadece
   backend sorgusunu çalıştırır. Ödeme Trendleri grafiği kanıtlanmış
   çalışan `echarts_timeseries_line`'a çevrildi.

---

## 10. Streamlit Arayüzü (`app/app.py`, http://localhost:8501)

7 sekme:

| Sekme | İşlev |
|---|---|
| **Genel Bakış** | 4 KPI kartı + diğer sekmelerin özeti |
| **İş Analizleri** | 7 iş sorusu grafiği, otomatik HTML/MD rapor, Brezilya haritası (harita/bar geçişli), şikayet analizi (LLM) |
| **Veri Gezgini** | Bronze/Silver/Gold'daki herhangi bir tabloyu incele, otomatik grafik önerileri |
| **Canlı Operasyon** | Kafka + Spark Structured Streaming canlı simülasyon kontrolü |
| **AI Analisti** | Türkçe soru → DuckDB SQL (lokal LLM) → sonuç + yorum |
| **Risk Tahmini** | Teslimat gecikmesi tahmin modeli arayüzü |
| **Veri Modeli** | Medallion mimarisi diyagramı + star schema referansı |

Tema: `.streamlit/config.toml` + `app/ui_theme.py` (özel CSS, marka renkleri,
Plotly teması).

---

## 11. Kafka + Gerçek Zamanlı Akış

- `docker/docker-compose-kafka.yml` — tek-node KRaft broker
- `streaming/producer.py` — tarihsel siparişleri gerçek zamanlıymış gibi Kafka'ya replay eder
- `streaming/stream_job.py` — Spark Structured Streaming, 30 sn'lik pencerelerde canlı agregasyon
- Çıktı: `data/lake/streaming/{timeline,by_state,by_category}.parquet`, Streamlit'te 3 sn'de bir yenilenir
- `streaming/manager.py` — pidfile tabanlı, arayüzden başlat/durdur

---

## 12. Yerel LLM Kullanımı (Ollama)

| Model | Nerede | Görev |
|---|---|---|
| `qwen2.5-coder:3b` | AI Analisti sekmesi | Doğal dil → DuckDB SQL üretimi |
| `qwen2.5:3b` | AI Analisti sekmesi | Sorgu sonucuna 2-3 cümlelik Türkçe yorum |
| `qwen2.5:3b` | İş Analizleri → Şikayet Analizi | Düşük puanlı Portekizce yorumları Türkçe şikayet temalarına özetler (iki adımlı: İngilizce analiz → ayrı çeviri; tek adımda dil karıştırıyordu) |

Model isimleri `OLLAMA_MODEL`/`OLLAMA_INSIGHT_MODEL` env değişkenleriyle
değiştirilebilir. `llama3.1:latest` (4.9GB) denendi ama 8GB RAM'de zaman
aşımına uğradı, kullanılmadı.

---

## 13. ML Modeli — Teslimat Gecikmesi Tahmini (`pipeline/delivery_model.py`)

- **Model:** `LogisticRegression(class_weight="balanced")` — sınıf oranı ~%93/%7 dengesiz
- **Hedef:** sipariş, tahmini süreden (`estimated_days`) daha geç mi teslim oluyor
- **Veri sızıntısı yok:** yalnızca sipariş anında bilinen bilgiler kullanılır
  (fiyat, kargo, kategori, eyaletler, tahmini gün, ay/gün); gerçek teslimat
  süresi özellik olarak kullanılmaz.
- **ROC-AUC: 0.70**
- Doğrulanan örnek: uzak eyalet (RR, Amazon) → %97 risk, aynı eyalet içi (SP→SP) → %50 risk — coğrafi haritadaki teslimat süresi örüntüsüyle tutarlı.
- Eğitim scripti: `pipeline/train_delivery_model.py` — `python -m pipeline.train_delivery_model`

---

## 14. FastAPI Mikroservisi (`api/`, http://localhost:8000)

Teslimat modeli, Streamlit'e gömülü kalmak yerine bağımsız bir REST API
olarak da sunuluyor — **tek model kaynağı** (`.joblib`), **iki istemci**.

| Endpoint | İşlev |
|---|---|
| `GET /health` | model yüklü mü, model dosya yolu |
| `GET /options` | geçerli eyalet (27) / kategori (74) listesi |
| `POST /predict` | Pydantic doğrulamalı istek → gecikme olasılığı + risk seviyesi |

- Swagger UI: `/docs` (otomatik)
- `docker/Dockerfile.api` + `docker-compose-api.yml`, `HEALTHCHECK` ile
- `data/lake` volume olarak mount edilir — model container'a gömülü değil, Streamlit ile aynı dosyayı paylaşır

---

## 15. Test & CI

- **9 pytest testi** (`tests/`) — `pipeline/transform.py`'deki silver/gold SQL
  dönüşümleri + ML pipeline, gerçek Kaggle verisine ihtiyaç duymadan
  in-memory DuckDB + sentetik pandas tablolarıyla test edilir.
- **37 dbt testi** — yukarıda.
- **`.github/workflows/ci.yml`** — her push/PR'da 2 iş: `pytest` ve
  `dbt run`+`dbt test` (gerçekçi, foreign-key tutarlı sentetik bronze
  fixture'ları `scripts/generate_ci_fixtures.py` ile üretilir).

---

## 16. Belgelenen Mühendislik Zorlukları

| # | Zorluk | Çözüm |
|---|---|---|
| 1 | dbt-core Python 3.14'ü desteklemiyor | Ayrı venv (`.venv-dbt`, `.venv-airflow`) |
| 2 | `dbt_project.yml`'de mutlak yol CI'da kırılıyordu | Göreceli yol + `dbt --vars` override |
| 3 | DuckDB tek-yazar kilidi Superset ile çakışıyordu | `access_mode=read_only` |
| 4 | Spark/MinIO `hadoop-aws` sürüm uyumsuzluğu | Spark'ın Hadoop istemcisiyle birebir sabitleme |
| 5 | IBGE geojson ters winding order → harita boyanmıyordu | Doğru yönde alternatif geojson kaynağı |
| 6 | Superset JSON/Rison/datetime/plugin-registry hataları | Bkz. Bölüm 9 |

---

## 17. Servis Portları & Kimlik Bilgileri

| Servis | URL | Kimlik |
|---|---|---|
| Streamlit | http://localhost:8501 | — |
| Superset | http://localhost:8088 | admin / admin |
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin |
| FastAPI Swagger | http://localhost:8000/docs | — |
| Kafka broker | localhost:9092 | — |
| Ollama | http://localhost:11434 | — |

---

## 18. Dizin Yapısı (özet)

```
BigData-Pipeline-Project/
├── api/                    # FastAPI mikroservisi
├── app/                    # Streamlit arayüzü + ui_theme + nl_query
├── airflow/dags/           # Airflow DAG
├── dbt_olist/              # dbt projesi (25 model, 37 test)
├── docker/                 # Tüm Dockerfile + docker-compose dosyaları
├── pipeline/               # Silver/Gold transform, ML modeli, config
├── processing/             # Spark ingest
├── presentation/           # PPTX sunum + konuşma metinleri
├── reports/                # REPORT.md (STUDY cevapları) + otomatik raporlar
├── scripts/                # setup_superset, setup_network, CI fixture üretici
├── streaming/              # Kafka producer + Spark Structured Streaming
├── tests/                  # pytest (9 test)
└── .github/workflows/      # CI (ci.yml)
```

---

## 19. Teslim Durumu

- Fork: `github.com/Vedat-ayaz/BigData-Pipeline-Project`
- PR: [#17](https://github.com/IsmailTosunTnyl/BigData-Pipeline-Project/pull/17) — `IsmailTosunTnyl/BigData-Pipeline-Project`'e açık
