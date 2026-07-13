# dbt Notes (Phase 3 — Proof of Concept)

Kapsam bilinçli olarak sınırlı: 2 gold modeli + 1 mart + 3 test. Amaç tam
migrasyon değil, "star schema dbt'ye nasıl taşınır + medallion yapısı nasıl
kurulur" sorusunun çalışan bir örneği.

## 1. dbt nedir, neden ELT aracı?

dbt (data build tool), veri **dönüşümlerini SQL SELECT'leri olarak** ifade
eden bir framework'tür. Kendisi veri işlemez, veri taşımaz; SQL'i derleyip
(Jinja şablonları + `ref`/`source` bağımlılık grafı) **mevcut sorgu
motoruna** gönderir — bizde bu motor Spark Thrift Server.

- **ETL** (bizim `pipeline.py`): veri hedefe yazılmadan *önce* dışarıdaki
  bir işlem motorunda (Spark job) dönüştürülür. Extract → Transform → Load.
- **ELT** (dbt): ham veri *önce* depoya yüklenir (bizde HDFS'e zaten
  yüklü), dönüşüm depolama katmanının kendi SQL motorunda çalışır.
  Extract → Load → Transform. dbt, bu T'nin yönetim aracıdır: bağımlılık
  sırası, tekrar üretilebilirlik, test, dokümantasyon.

Bizim kurulumda ikisi yan yana duruyor ve fark net görülüyor:
`pipeline.py` PySpark API'siyle *nasıl* hesaplanacağını yazar (imperative);
dbt modeli sadece sonucun *ne* olduğunu söyler (declarative SQL),
materialization'ı (`table`/`view`) konfigürasyonla seçilir.

## 2. Medallion eşlemesi

| Medallion | Bizim katman | Kim üretiyor | dbt'deki karşılığı |
|---|---|---|---|
| **Bronze** | `/olist/raw` | Spark (`pipeline.py`) | `source('bronze', ...)` |
| **Silver** | `/olist/cleaned` | Spark (`pipeline.py`) | `source('silver', ...)` |
| **Gold** | `/olist/star` + `/olist/gold` | Spark (star) **ve** dbt (gold_*) | `models/gold/`, `models/marts/` |

Şemalar Thrift Server kataloğuna `visualization/register_tables.py` ile
kaydedilir: `bronze.*` ve `silver.*` mevcut Parquet dizinlerini gösteren
external tablolardır (veri kopyalanmaz); `gold` veritabanı HDFS
`LOCATION`'ıyla oluşturulur ki dbt'nin ürettiği tablolar Thrift Server
container'ının geçici diskine değil HDFS'e yazılsın (bkz.
`reports/experiments.md` §c — warehouse dir dersi).

PoC sınırı: dbt yalnızca **silver → gold** dönüşümünü üstlenir;
bronze → silver temizliği Spark pipeline'da kalır. Tam migrasyonda temizlik
kuralları da dbt modeli olurdu. Çakışmayı önlemek için dbt tabloları ayrı
isim taşır (`gold_dim_customer`), Superset'in kullandığı star şeması
bozulmaz.

## 3. Modeller

- `gold_dim_customer` — `dim_customer`'ın dbt versiyonu (silver'dan).
- `gold_fact_order_items` — `fact_order_items`'ın dbt versiyonu: aynı
  grain (sipariş kalemi), aynı ölçüler (`price`, `freight_value`,
  `delivery_days`).
- `mart_monthly_revenue` — `queries.sql` #1'in view olarak
  malzemeleştirilmiş hâli; `{{ ref('gold_fact_order_items') }}` ile
  bağımlılık grafına girer (dbt önce fact'i, sonra mart'ı kurar).

Doğrulama: `gold.mart_monthly_revenue`, Spark tarafındaki aylık ciro
sorgusuyla birebir aynı sonuçları veriyor (örn. 2017-02 → 247.303,02).

## 4. Testler

dbt testi = "0 satır dönmesi gereken SQL". `schema.yml`'de bildirilir,
`dbt test` derleyip motorda koşturur:

- `gold_dim_customer.customer_id` → `unique` + `not_null`
- `gold_fact_order_items.order_id` → `not_null`

Bizim `verify_star_layer` task'ımızdan farkı: verify *elle yazılmış tek
sorgu*; dbt testleri *bildirimsel*, model başına ölçeklenir ve
`dbt build` içinde koşarak kalite kontrolünü dönüşümün parçası yapar.

## 5. Çalıştırma

dbt, kalıcı servis değil, kullan-at container olarak koşar
(`docker/Dockerfile.dbt` → `olist-dbt` imajı):

```bash
docker build -t olist-dbt:latest -f docker/Dockerfile.dbt docker
docker run --rm --network bigdata-net -e DBT_THRIFT_HOST=spark-thriftserver \
  -v "$PWD/dbt_project:/usr/app" olist-dbt:latest build --profiles-dir .
```

Airflow'daki opsiyonel `dbt_run` task'ı aynı imajı `dbt build` (run + test)
ile çağırır; deneysel olduğu için bilinçli olarak non-blocking'dir — dbt
düşse bile Superset'in kullandığı doğrulanmış star şeması etkilenmez.
