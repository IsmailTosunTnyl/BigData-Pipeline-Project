# Airflow Orchestration Notes (Phase 3)

Bu belge `dags/olist_pipeline_dag.py`'nin tasarımını anlatır: DAG
walk-through, operator seçimleri ve sınırları, kaynak konfigürasyonu.

---

## 1. Mimarideki yeri

```
[Airflow @8090]  --docker exec-->  [spark-master]      (pipeline.py, spark-submit)
  (orkestratör)  --docker exec-->  [spark-thriftserver] (register + verify, beeline)
                                        |
                                        v
                              [HDFS] --> [Superset @8088]
```

Airflow hiçbir veri işlemez; **ne zaman, hangi sırayla, başarılı mı**
sorularına cevap verir. Veriyi işleyen kod Faz 1-2'dekiyle birebir aynı
(`processing/pipeline.py`, `visualization/register_tables.py`) — Airflow bu
adımları elle çalıştırdığımız komutların otomatikleştirilmiş hâlidir.

## 2. DAG walk-through

`olist_pipeline` — `schedule=None` (demo için elle tetiklenir), `catchup=False`.

1. **`spark_ingest_and_transform`** — `docker exec spark-master spark-submit
   ... pipeline.py --storage hdfs`. RAW → CLEANED → STAR katmanlarının tamamı.
   Pipeline her katmanı `mode("overwrite")` ile yazdığı için task
   **idempotent**: aynı gün iki kez koşarsa sonuç aynı, artık dosya kalmaz.
2. **`register_tables`** — `python3 /repo/visualization/register_tables.py`.
   Star tablolarını Thrift Server kataloğuna `CREATE TABLE IF NOT EXISTS ...
   LOCATION` ile kaydeder; veri kopyalamaz. Elle kullandığımız script'in
   aynısı — orkestrasyon, iş mantığını çoğaltmadı.
3. **`verify_star_layer`** — 7 star tablosunun satır sayısını tek SQL'de
   (`UNION ALL` + `MIN`) Thrift üzerinden okur; en küçük sayı 0 ise task
   **fail** olur. Bilinçli tercih: doğrulama, Superset'in kullandığı
   **aynı arayüzden** (Thrift/beeline) yapılır — yeşil koşu "dashboard
   gerçekten sorgulayabilir" demektir. Hem "pipeline yazdı ama boş yazdı"
   hem "tablolar kayıtlı değil" durumlarını tek kapıda yakalar.

Zincir sıkı sıralıdır (`A >> B >> C`): kayıt, veri yazılmadan; doğrulama,
kayıt olmadan anlamsızdır.

## 3. Operator seçimi: neden BashOperator + docker exec?

Airflow container'ından Spark container'ına iş göndermek için üç aday vardı:

| Seçenek | Neden reddedildi / seçildi |
|---|---|
| **SparkSubmitOperator** | Airflow container'ı Spark driver olurdu: imaja Java + PySpark 3.3.0 kurmak, sürümleri cluster'la birebir eşlemek, `/app` mount'unu taşımak gerekirdi. Kırılgan ve ağır — reddedildi. |
| **DockerOperator** | Her task için **yeni** container yaratır. İşimiz zaten çalışan `spark-master` içinde koşmalı (doğru Spark, doğru mount, doğru config orada). Yanlış soyutlama — reddedildi. |
| **BashOperator + `docker exec`** ✅ | Docker socket'i Airflow container'ına mount edildi, imaja yalnızca statik docker CLI eklendi (`Dockerfile.airflow`). Task, komutu mevcut container'ın içinde çalıştırır — elle yaptığımızın otomasyonu. En az hareketli parça. |

**Sınırlar (boundaries) — bu seçimin bilinen maliyetleri:**
- **docker.sock = root-eşdeğeri yetki.** Socket'i mount etmek, Airflow
  container'ına host'taki Docker'ın tamamını yönetme yetkisi verir. Tek
  kullanıcılı POC'de kabul edilebilir; üretimde socket proxy (yalnız
  `exec`'e izin veren), uzak Spark API'si ya da Kubernetes operator'ları
  tercih edilir.
- **Loglar iki yerde.** Airflow task logu `docker exec`'in stdout'unu
  yakalar (spark-submit çıktısı görünür) ama executor logları Spark
  UI'da kalır.
- **Konfig sızıntısı yok ama isim bağımlılığı var.** DAG, container
  adlarına (`spark-master`, `spark-thriftserver`) bağlıdır; compose
  dosyalarında `container_name` sabitlendiği için sorun çıkmaz, ama bu
  bir sözleşmedir.

## 4. Kaynak konfigürasyonu (resource config)

Hedef: tek makinede HDFS + Spark + Superset + MinIO'nun yanında **hafif**
bir orkestratör.

- **LocalExecutor** — task'lar scheduler process'inin alt process'leri
  olarak koşar; ayrı worker/queue (Celery, Redis) yok. Zincirimiz zaten
  sıralı, dağıtık executor israf olurdu. (SequentialExecutor seçmedik:
  SQLite'a kilitlenir ve tek task'a düşer; LocalExecutor + Postgres,
  gerçekçi ama hâlâ hafif orta yol.)
- **Tek container'da webserver + scheduler** — resmî compose'un aksine
  (5+ servis: redis, worker, triggerer, flower...) iki process tek
  container'da. RAM: toplam ~1 GB civarı.
- Kısılan ayarlar: `PARALLELISM=4`, `MAX_ACTIVE_TASKS_PER_DAG=4`,
  webserver `WORKERS=2` (varsayılanlar 32/16/4).
- **Metadata DB: postgres:15-alpine** (`airflow_db` named volume) — koşu
  geçmişi container silinse de kalır.
- **Ağır iş Airflow'da değil.** spark-submit Spark cluster'ında koşar;
  Airflow task process'i sadece `docker exec`'in dönmesini bekler
  (~birkaç MB). Bu yüzden LocalExecutor'ın "aynı makinede koşma" zaafı
  bizi etkilemez.
- `retries=0` (demo netliği: fail görünür kalsın), `execution_timeout=30m`
  (asılı kalan spark-submit DAG'ı sonsuza dek bloklamasın).

## 5. İlk koşulardan öğrenilenler (operasyonel notlar)

İlk yeşil koşuya giden yolda DAG iki gerçek sorun yakaladı — ikisi de
orkestrasyonun değerini gösteriyor:

1. **Katalog, en son koşan backend'i gösterir.** `--storage minio`
   koşusundan sonra metastore'daki tablo kayıtları `s3a://` yollarına
   işaret ediyordu. HDFS-modu koşu, tabloyu overwrite (hatta `DROP`)
   edebilmek için bile s3a sınıfına ihtiyaç duydu ve
   `ClassNotFoundException` ile düştü. Ders: *orkestre edilen iş, ortamın
   her geçerli durumunu kaldırabilmeli.* Çözüm: DAG'daki spark-submit
   her zaman `--packages org.apache.hadoop:hadoop-aws:3.3.2` ile koşar
   (jar'lar ivy cache'te, indirme maliyeti yok) ve pipeline yazmadan önce
   `DROP TABLE IF EXISTS` ile tabloyu güncel backend'e yeniden bağlar.
2. **DAG, iki gündür kimsenin fark etmediği bir arızayı buldu.**
   `register_tables` task'ı "container is not running" ile düştü:
   Thrift Server, iki gün önceki MinIO koşusu sırasında bellek
   baskısından OOM-killed olmuş ve `docker-compose-spark.yml`'de
   `restart` politikası olmadığı için bir daha kalkmamıştı. Dashboard
   kurulu olduğu için kimse sorgu atmamış, arıza görünmez kalmıştı.
   Zincirin her halkasını her koşuda doğrulayan bir DAG, bu tür sessiz
   arızaları ilk koşuda yüzeye çıkarır.
3. **OOM tekrarladı → kalıcı çözüm.** Bir sonraki koşuda thriftserver,
   pipeline task'ı koşarken (bellek baskısı en yüksekken) yeniden
   OOM-killed oldu. Tek seferlik `docker start` yerine iki kalıcı önlem
   alındı: spark servislerine `restart: unless-stopped` eklendi
   (OOM sonrası ~1 dk'da kendiliğinden döner) ve `register_tables` task'ı
   başlamadan önce beeline `SELECT 1` ile thriftserver'ın hazır olmasını
   bekleyen bir döngü kazandı (maks 5 dk). Ders: orkestrasyon, bağımlı
   servislerin *geçici* yokluğunu tolere etmeli; kalıcı yokluğu ise
   görünür kılmalı.
4. **Ephemeral katalog + kalıcı veri = çarpışma.** Thriftserver yeniden
   yaratılınca container içindeki Derby kataloğu silindi; `register_tables`
   her şeyi yeniden kurdu ama dbt'nin CTAS'ı, HDFS'te önceki koşudan kalan
   `/olist/gold/*` dizinlerine çarptı ("associated location already
   exists"). Bu arada opsiyonel `dbt_run` task'ının non-blocking tasarımı
   tam planlandığı gibi çalıştı: dbt içten düştü, pipeline yeşil kaldı,
   arıza logda görünür kaldı. Kalıcı çözüm: katalog artık
   `thrift_catalog` named volume'unda (`cd /catalog`) — katalog ile veri
   dizinleri bir daha birbirinden kopamaz.

## 6. Çalıştırma

```bash
docker compose -f docker/docker-compose-airflow.yml up -d --build
# UI: http://localhost:8090  (admin/admin)  — DAG: olist_pipeline
```
8080 Spark master UI'da olduğu için webserver host'ta **8090**'a eşlendi
(`"8090:8080"` — container içinde yine 8080; bkz. reports/experiments.md §a).
