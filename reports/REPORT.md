# Olist Big Data Pipeline — Rapor

Bu rapor, repodaki üç fazın (Ingest & Visualize / Building Data Pipeline /
Re-Construct The Data Pipeline) STUDY sorularını sırayla, projedeki gerçek
kod ve rakamlara referansla yanıtlar.

---

## Faz 1 — Ingest & Visualize

Olist veri seti (9 CSV, ~1.45M satır toplam) Kaggle'dan indirildi
(`scripts/download_dataset.py`), Apache Spark ile okunup Parquet olarak
yazıldı (`processing/analysis.py`). Ingest hem yerel dosya sistemine
(`data/lake/bronze/`, varsayılan/hızlı yol) hem de **MinIO**'ya
(`s3a://olist-data/bronze/`, Spark'ın `hadoop-aws:3.4.2` paketiyle S3A
üzerinden) yazılacak şekilde parametrik hale getirildi:

```bash
python processing/analysis.py                              # yerel (varsayılan)
python processing/analysis.py --target s3a://olist-data/bronze   # MinIO
```

MinIO'ya yazım doğrulandı: 9 tablo, 18 parquet nesnesi, 54 MB
(`docker compose -f docker/docker-compose-minio.yml up -d` sonrası
`mc du myminio/olist-data/bronze` ile teyit edildi). HDFS yerine MinIO
tercih edildi çünkü README "HDFS veya MinIO" seçeneğini eşdeğer sunuyor ve
MinIO tek container ile çalışırken HDFS NameNode+DataNode ikilisi çok daha
fazla kaynak istiyor — 8 GB RAM'lik geliştirme makinesinde Kafka, Ollama ve
Streamlit ile aynı anda çalışabilmesi için MinIO seçildi.

**Superset** bağlantısı Faz 3'te kurulan dbt-duckdb ambarına (aşağıya bakınız)
yapıldı; `scripts/setup_superset.py` REST API üzerinden veritabanı
bağlantısını, 5 dataset'i ve 5 grafiği (aylık gelir, kategori bazlı gelir,
eyalet bazlı satış, eyalet bazlı teslimat süresi, kategori bazlı review
skoru) otomatik oluşturur ve bir dashboard'da toplar
(`http://localhost:8088/superset/dashboard/2/`, admin/admin).

---

## Faz 2 — Building Data Pipeline (STUDY)

### 1. Veri temiz mi? Temiz veri ne demektir? Duplike var mı, varsa gider

**Temiz veri**, bu proje bağlamında şu dört özelliği taşıyan veridir:
(a) her varlığın (sipariş, müşteri, ürün...) tekil bir anahtarla bir kez
temsil edilmesi (de-duplication), (b) tipin doğru olması (tarih alanları
`TIMESTAMP`, id'ler `VARCHAR`, tutarlar `DOUBLE` — string olarak kalmaması),
(c) eksik/tutarsız referansların (örn. çeviri tablosunda karşılığı olmayan
kategori adı) açıkça ele alınmış olması, (d) iş sorularını yanıtlamak için
gereken tüm kolonların erişilebilir ve doğru graine (satır düzeyine) sahip
olması. Ham CSV'ler bu kriterlerin hiçbirini garanti etmiyordu.

**Bulunan duplike'ler ve çözümü** (bkz. `dbt_olist/models/staging/`):

| Tablo | Sorun | Çözüm | Ham → Temiz |
|---|---|---|---|
| `geolocation` | Aynı posta kodu için binlerce tekrar eden lat/lng ölçümü | Posta kodu (`zip_code_prefix`) bazında `GROUP BY` + `AVG(lat)`/`AVG(lng)`/`MODE(city)` | **1.000.163 → 19.015** satır (%98 azalma) |
| `reviews` | Aynı `review_id` birden fazla kez (müşteri yorumunu güncellediğinde) | `ROW_NUMBER() OVER (PARTITION BY review_id ORDER BY review_answer_timestamp DESC)` ile en güncel kaydı tut | **99.224 → 98.410** satır |
| `orders`, `order_items`, `payments`, `customers`, `sellers` | Olası birebir tekrar eden satırlar | `SELECT DISTINCT` | Değişiklik yok (99.441 / 112.650 satır) — ham veride tam tekrar yoktu, ama kontrol dbt testleriyle (`unique` testi) her çalıştırmada garanti altına alınıyor |
| `products` | Kategori adı Portekizce, çeviri tablosunda bazı kategoriler eksik | `LEFT JOIN` + `COALESCE(..., 'unknown')` | Kayıp veri yerine açık `unknown` etiketi |

Tüm bu kurallar artık kod olarak `dbt_olist/models/staging/*.sql` içinde
yaşıyor ve `dbt_olist/models/staging/schema.yml` + `marts/schema.yml`
içindeki **37 dbt testiyle** (unique/not_null/relationships) her
`dbt run` sonrası otomatik doğrulanıyor — "temiz kaldığını" bir kerelik
gözlemden ziyade sürekli garanti eden bir mekanizma bu.

### 2. Girdi verisine göre çıktı nasıl tasarlandı? Gerekçe

Çıktı, doğrudan **iş sorularının erişim örüntüsünden geriye doğru**
tasarlandı. Yedi iş sorusunun tamamı şu üç örüntüden birine giriyor:
(1) bir ölçümü zaman içinde toplama (aylık gelir, ödeme trendi),
(2) bir ölçümü bir boyuta göre gruplama/sıralama (kategori/satıcı/eyalet
bazlı gelir, review skoru), (3) iki ölçümü aynı boyutta karşılaştırma
(teslimat süresi vs eyalet). Bu üç örüntü de **star schema** ile
doğal olarak karşılanır: `GROUP BY` her zaman bir dimension kolonuna,
agregasyon her zaman bir fact kolonuna gider. Bu yüzden çıktı ham CSV'lerin
birebir yansıması değil, iş sorularının ihtiyaç duyduğu graine (sipariş
kalemi, sipariş, ödeme, review) indirgenmiş, önceden join'lenmiş
fact/dimension tabloları olarak tasarlandı — her sorgu tek bir fact + en
fazla 1-2 dimension join'i ile cevaplanabiliyor (bkz. aşağıdaki eşleme
tablosu).

### 3. ETL mi ELT mi? Neden? dbt açıklaması

Bu projede **ELT** yaklaşımı benimsendi: ham veri önce olduğu gibi
(Bronze) yüklenir, dönüşüm mantığı (temizlik, de-duplication, boyutsal
modelleme) hedef ortamın (DuckDB) kendi SQL motorunda, veri zaten
yüklendikten *sonra* çalıştırılır — ayrı bir transform sunucusu/aşaması
yoktur.

**Neden ELT, ETL değil:**
- Modern kolon-bazlı motorlar (DuckDB, Spark SQL) transform'u kaynakta
  yapmaktan daha hızlı ve daha ucuz hale getirdi; ham veriyi olduğu gibi
  tutmak, dönüşüm mantığı değiştiğinde (ör. yeni bir iş sorusu geldiğinde)
  ham veriyi yeniden çekmeye gerek bırakmaz — sadece SQL'i değiştirip
  yeniden çalıştırmak yeterli.
- Bronze katmanı ham haliyle saklandığı için **denetlenebilirlik** ve
  **yeniden işlenebilirlik** (reprocessing) kazanılır: silver/gold'daki bir
  hata keşfedildiğinde kaynağa dönmeden, sadece transform SQL'ini düzeltip
  `dbt run` ile yeniden hesaplanabilir.
- **dbt tam olarak bunun aracıdır.** dbt ("data build tool"), transform
  adımını ayrı bir servis/job olarak değil, hedef veritabanının SQL motoru
  üzerinde çalışan, versiyonlanabilir, test edilebilir SQL şablonları
  (`models/`) olarak tanımlar. `{{ ref() }}` ile modeller birbirine
  bağımlılık zinciriyle referans verir (DAG), `{{ source() }}` ham
  tabloları işaretler, `schema.yml` ile her modele veri kalite testi
  eklenir, `dbt docs generate` ile bağımlılık grafiği (lineage) otomatik
  çıkar. Bu projede dbt-duckdb adapter'ı kullanılarak tüm silver+gold
  transform'u `dbt_olist/` altında **25 model + 37 test** olarak
  yeniden yazıldı (bkz. Faz 3).

### 4. Mimari katmanları / mantığını açıkla

Medallion mimarisi üç katmandan oluşur, her katman bir önceki katmanın
üzerine belirli bir sorumluluğu ekler:

```
CSV (ham)
   │  Apache Spark: schema inference + Parquet'e yaz
   ▼
BRONZE   — CSV'nin birebir Parquet kopyası. Sorumluluk: sadece format
           dönüşümü (satır/sütun bazlı okumadan kolon bazlı depolamaya).
           Hiçbir iş kuralı, temizlik ya da varsayım burada YOK — bir
           şey yanlış giderse kaynağa hiç dönmeden buradan yeniden
           başlanabilir.
   │  dbt staging modelleri (models/staging/*.sql)
   ▼
SILVER   — de-duplication + tip düzeltme + eksik veri kuralları
           (bkz. STUDY-1). Sorumluluk: "bu veriye güvenilebilir mi?"
           sorusunun cevabı burada üretilir; her tablonun birincil
           anahtarı `unique`+`not_null` testleriyle garanti edilir.
   │  dbt marts modelleri (models/marts/*.sql)
   ▼
GOLD     — boyutsal model (star schema): 5 dimension + 4 fact.
           Sorumluluk: iş sorularının doğrudan cevaplanabileceği,
           önceden join'lenmiş, iş anlamı taşıyan tablolar.
   │  dbt marts/business modelleri
   ▼
BUSINESS — 7 iş sorusunun kendisi (q1..q7), gold katmanın üstünde ince bir
           görünüm katmanı. Sorumluluk: Superset/Streamlit'in doğrudan
           bağlanacağı, iş dilinde adlandırılmış son yüzey.
```

Katmanlar arasındaki sınır **net ve tek yönlüdür** (bronze→silver→gold,
asla tersi): bir üst katman alt katmanın çıktısını girdi olarak alır ama
alt katman hiçbir zaman üst katmana bağımlı değildir. Bu, hangi katmanda
bir hata olduğunu izole etmeyi kolaylaştırır (dbt testi silver'da
patlıyorsa sorun temizlik kuralında, gold'da patlıyorsa join/agregasyon
mantığındadır).

### 5. Star schema(lar) — fact & dimension tabloları ve iş sorularına cevapları

**Dimension tablolar** (5): `dim_date`, `dim_customer`, `dim_seller`,
`dim_product`, `dim_geo` — her biri "hangi eksende dilimleme yapılacağını"
tanımlar (ne zaman, kim, kim tarafından, ne, nerede).

**Fact tablolar** (4), her biri farklı bir grain'de ölçüm taşır:

| Fact | Grain | Taşıdığı ölçüm |
|---|---|---|
| `fact_order_items` | sipariş kalemi | `price`, `freight_value`, `gross_revenue` |
| `fact_orders` | sipariş | `delivery_days`, `estimated_days` |
| `fact_payments` | ödeme | `payment_value`, `payment_installments` |
| `fact_reviews` | review | `review_score` |

**İş Sorusu → Fact/Dimension eşleme tablosu** (README'deki tablonun
doldurulmuş hali; kaynak: `dbt_olist/models/marts/business/*.sql`):

| İş Sorusu | Fact Table | Dimensions |
|---|---|---|
| Aylık gelir (Monthly revenue) | `fact_order_items` | `dim_date` |
| Kategori bazlı gelir (Revenue by product category) | `fact_order_items` | `dim_product` |
| En iyi satıcılar (Top-performing sellers) | `fact_order_items` | `dim_seller` |
| Eyalet bazlı satış (Sales by customer state) | `fact_order_items` | `dim_customer` |
| Eyalet bazlı ort. teslimat süresi (Average delivery time by state) | `fact_orders` | `dim_customer` |
| Ödeme yöntemi trendleri (Payment method trends) | `fact_payments` | `dim_date` |
| Kategori bazlı ort. review skoru (Average review score by category) | `fact_reviews` (+ `fact_order_items` köprü) | `dim_product` |

Son satırda `fact_reviews`'in `dim_product`'a doğrudan yabancı anahtarı
olmadığı için (review, ürün değil sipariş seviyesinde tutuluyor)
`fact_order_items` bir **köprü (bridge)** olarak kullanılır:
`fact_reviews ⋈ fact_order_items ⋈ dim_product`. Bu, star schema'da nadir
olmayan, "fact-to-fact join" olarak bilinen bir örüntüdür ve iki ölçümün
(review skoru + ürün kategorisi) farklı grain'lerde tutulmasının doğal
sonucudur.

### 6. Python / SQL kullanımı

Proje her ikisini de katmanına uygun şekilde kullanır: **Python**
orkestrasyon ve I/O için (Spark ingest, Airflow DAG, Streamlit/Superset
entegrasyonu, Kafka producer/streaming job), **SQL** (dbt modelleri
+ DuckDB) tüm veri dönüşümü ve iş mantığı için. Dönüşüm mantığının SQL'de
olması, dbt'nin test/lineage/versiyonlama araçlarından tam olarak
yararlanmayı mümkün kılar.

---

## Faz 3 — Re-Construct The Data Pipeline (STUDY)

### 1. Apache Airflow'un çekirdek bileşenleri (1 cümle)

Bir Airflow kurulumu; **DAG** (görevler arası bağımlılığı tanımlayan
yönlendirilmiş çevrimsiz graf), **Scheduler** (DAG'ları hangi görevin ne
zaman çalışacağına karar verip tetikleyen süreç), **Executor** (görevlerin
fiilen nerede/nasıl çalıştırılacağını belirleyen bileşen — bu projede
tek-node lokal demo olduğu için `SequentialExecutor`), **Metadata
Veritabanı** (DAG/görev/çalıştırma geçmişinin tutulduğu veritabanı — bu
projede SQLite) ve **Webserver**'dan (Airflow UI) oluşur; bunların hepsi
tek bir cümlede özetlenecek olursa: *Scheduler, metadata veritabanındaki
DAG tanımlarını okuyup uygun zamanda görevleri Executor aracılığıyla
çalıştırır, Webserver ise bu süreci izlemek için bir arayüz sunar.*

### 2. Airflow ile ingest + dbt (star schema) otomasyonu

**DAG:** `airflow/dags/olist_pipeline_dag.py` — `olist_pipeline` DAG'ı,
4 görevlik doğrusal bir zincir:

```
ingest_bronze  →  dbt_run  →  dbt_test  →  refresh_dashboards
(Spark)           (silver+gold)  (37 test)   (meta veri + Superset
                                              health-check)
```

DAG, `airflow dags test olist_pipeline 2026-01-01` ile uçtan uca
çalıştırılıp **4 görevin de SUCCESS** döndürdüğü doğrulandı (bkz.
`reports/last_pipeline_run.json` — bu dosya `refresh_dashboards`
görevinin ürettiği gerçek çalışma kaydı).

**Mimari kararların gerekçesi (walk-through):**

- **Neden Airflow kendi sanal ortamına (`.venv-airflow`) kurulmadı da
  görevler `BashOperator` ile dış venv'lerdeki yorumlayıcıları
  çağırıyor?** Çünkü bu üç bileşenin (PySpark+Java17, dbt-core, Airflow)
  bağımlılıkları birbiriyle çakışıyor — en somut örnek: **dbt-core, Python
  3.14'ü henüz desteklemiyor** (mashumaro kütüphanesinde
  `UnserializableField` hatası veriyor), bu yüzden dbt için ayrı bir
  Python 3.11 venv'i (`.venv-dbt`) kurmak zorunda kalındı. Üç ayrı venv'i
  (`.venv` = Spark/uygulama, `.venv-dbt` = dbt, `.venv-airflow` = Airflow)
  tek bir ortamda birleştirmeye çalışmak yerine, Airflow görevlerini
  `BashOperator` ile **her aracın kendi izole ortamında** çalıştırmak
  seçildi — bu, `PythonOperator` yerine `BashOperator` kullanma kararının
  doğrudan gerekçesidir.
- **Neden `dbt_run` ve `dbt_test` tek görev değil, iki ayrı görev?**
  Bir transform hatası (build başarısız) ile bir veri kalite hatası (build
  başarılı ama test başarısız, ör. bir foreign key artık eşleşmiyor)
  kavramsal olarak farklı sorunlardır ve Airflow arayüzünde/loglarında bu
  ikisinin ayrı görevler olarak görünmesi hangi aşamada başarısız
  olunduğunu anında söyler.
- **Neden `refresh_dashboards` bir `PythonOperator`?** Bu görev dış bir
  süreç çalıştırmıyor (sadece bir JSON meta dosyası yazıyor ve Superset'in
  ayakta olup olmadığını best-effort kontrol ediyor), bu yüzden bir Bash
  alt-süreci başlatmanın getirisi yok; ayrıca Superset kapalıyken bile
  DAG'ın kırılmadan tamamlanması gerektiği için hata toleranslı
  (`try/except OSError`) yazıldı — bu **açık bir sınır**: bu görev
  Superset'i *zorunlu* değil, *best-effort* olarak bilgilendirir.
- **Kaynak konfigürasyonu:** Tek node lokal demo olduğu için özel bir
  Airflow pool/queue tanımlanmadı; her görev `default_args` içinde
  `retries=1`, `retry_delay=2 dakika`, `execution_timeout=10 dakika` ile
  sınırlandı — bu sınırlar, üretimde her görevin kendi kaynak grubuna
  (ör. Spark görevleri için ayrı bir worker pool) taşınacağı öngörüsüyle
  bilinçli olarak gevşek tutuldu.

### 3. Star schema'nın dbt projesine göçü + Medallion mimarisi

Önceki (Faz 2) star schema, elle yazılmış Python/DuckDB SQL'iydi
(`pipeline/transform.py` içindeki `SILVER_SQL`/`GOLD_SQL` sözlükleri).
Bu, Faz 3'te **tamamen bir dbt projesine göçürüldü**: `dbt_olist/`
altında 9 staging modeli (silver), 9 mart modeli (5 dim + 4 fact, gold),
7 iş sorusu modeli (business) — toplam **25 model**, artı
`schema.yml` dosyalarında tanımlı **37 veri kalite testi**
(`unique`, `not_null`, `relationships`).

```
[ Olist CSVs ] --> [ Apache Spark ] --> [ MinIO / Yerel (Bronze Parquet) ]
                                              │
                                              ▼ (dbt: models/staging/*.sql)
                                     [ DuckDB (main_staging şeması) ]
                                         Silver — de-dup + tip düzeltme
                                              │
                                              ▼ (dbt: models/marts/*.sql)
                                     [ DuckDB (main_marts şeması) ]
                                         Gold — star schema (5 dim + 4 fact)
                                              │
                                              ▼ (dbt: models/marts/business/*.sql)
                                     [ DuckDB (main_business şeması) ]
                                         Business — 7 iş sorusu view'ı
                                              │
                                              ▼
                                   [ Superset (5 grafik + dashboard) ]
                                   [ Streamlit UI (otonom görselleştirme) ]
```

Bu, README'nin Faz 3 diyagramındaki `Airflow → Spark → MinIO/HDFS → dbt →
Analytical DB (Silver/Gold) → Superset` akışının doğrudan karşılığıdır;
tek fark, "Apache Doris/Analitik DB" yerine **DuckDB** kullanılmasıdır —
gerekçe: DuckDB, dbt-duckdb adapter'ı ile sıfır-servis (embedded, ek
container gerektirmez) çalışır ve bu ölçekteki veri (toplam ~1.45M ham
satır) için ayrı bir dağıtık OLAP motoru çalıştırmanın getirisi yoktur;
tek node lokal geliştirme ortamında (8 GB RAM) Doris/ClickHouse gibi bir
JVM/dağıtık motor çalıştırmak, zaten çalışan Kafka+Ollama+Streamlit+
Airflow+Superset yığınıyla birlikte kaynakları zorlardı.

**Mimarinin faydaları** (gözlemlenen, varsayımsal değil):
- **Test edilebilirlik**: Eski `transform.py` yaklaşımında bir kolonun
  `NULL` olup olmadığını kontrol etmek için elle bir sorgu yazmak
  gerekiyordu; dbt'de bu `schema.yml`'e bir satır eklemekle olur ve her
  `dbt test` çalıştığında otomatik doğrulanır (37 test, hepsi geçiyor).
- **Bağımlılık grafiği otomatik çıkar**: `dbt docs generate` ile
  `dbt_olist/target/index.html` üretildi — hangi modelin hangi modele
  bağımlı olduğu (staging→marts→business) manuel diyagram çizmeden
  görselleşiyor.
- **Yeniden hesaplama tek komut**: Bronze değiştiğinde `dbt run` tüm
  silver+gold+business zincirini doğru sırada (dbt'nin kendi bağımlılık
  çözümlemesiyle) yeniden kurar; hangi SQL'in hangi sırada çalışacağını
  elle yönetmeye gerek yoktur (eski `transform.py`'de bu sıralama elle,
  Python sözlük sırasına güvenerek yapılıyordu).

### 4. Yeniden yapılandırmanın zorlukları

- **Python sürüm uyumsuzluğu**: dbt-core, ana uygulamanın çalıştığı
  Python 3.14'te `mashumaro` kütüphanesi üzerinden çöküyordu
  (`UnserializableField`). Çözüm: dbt için ayrı bir Python 3.11 venv'i.
  Bu, "tek sanal ortam" varsayımının üç farklı aracın (Spark, dbt,
  Airflow) her birinin kendi sürüm gereksinimleri karşısında
  sürdürülemez olduğunu gösterdi.
- **Göreceli yol / çalışma dizini bağımlılığı**: dbt'nin external
  source tanımında (`meta.external_location`) başlangıçta göreceli yol
  (`../data/lake/bronze`) kullanıldı; bu, `dbt run`'ın her zaman
  `dbt_olist/` dizininden çalıştırılacağını varsayıyordu. Superset
  container'ının (tamamen farklı bir dosya sistemi/cwd) bu view'ları
  sorgulaması gerekmese de (Superset yalnızca fiziksel tablo olan
  gold/business katmanını sorguluyor), ileride başka bir istemcinin
  staging view'larını farklı bir dizinden sorgulaması kırılgan olurdu;
  bu yüzden mutlak yola geçildi.
- **DuckDB tek-yazar kilidi**: Superset'in dbt'nin ürettiği
  `warehouse.duckdb` dosyasına bağlanması, DuckDB'nin dosya bazlı
  tek-yazar/çoklu-okuyucu kilit modeliyle karşı karşıya geldi — Superset
  container'ı dosyayı ilk açtığında bir kilit tutuyor, bu da aynı anda
  `dbt run` ile yeniden yazmayı engelleyebiliyor. Kısa vadeli çözüm:
  Superset'in SQLAlchemy URI'sine `?access_mode=read_only` eklendi;
  operasyonel kural olarak, `dbt run` sırasında Superset sorgu
  çalıştırmıyorsa (ya da container yeniden başlatılırsa) çakışma
  yaşanmıyor — üretimde bu, DuckDB yerine gerçek bir istemci-sunucu
  OLAP motoruna (ör. ClickHouse) geçilerek kalıcı olarak çözülür.
- **Spark + MinIO S3A jar uyumu**: Spark 4.1.2'nin bündle ettiği Hadoop
  istemci sürümü (3.4.2) ile `hadoop-aws` paketinin **birebir aynı sürüm**
  olması gerekiyordu; aksi halde `NoSuchMethodError` türü sınıf yolu
  çakışmaları oluşur. Çözüm: `spark.jars.packages` içinde
  `org.apache.hadoop:hadoop-aws:3.4.2` açıkça sabitlendi (Spark'ın
  otomatik seçtiği sürüme güvenilmedi).
