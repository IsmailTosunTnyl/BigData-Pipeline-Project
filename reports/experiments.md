# Deneyler ve Gözlemler

Bu belge, Olist pipeline'ını kurarken bilinçli olarak yaptığımız
denemeleri ve container ortamına dair öğrendiklerimizi toplar. Her madde
**Deney / Gözlem / Öğrenilen** yapısında.

---

## a) MinIO dış portunu bilinçli değiştirmek (port çakışması)

**Deney.** `docker-compose-minio.yml` başlangıçta MinIO S3 API'sini
`"9000:9000"` ile yayınlıyordu. Ama HDFS NameNode
(`docker-compose-hdfs.yml`) host'un 9000 portunu zaten tutuyor. İki stack
aynı anda ayaktayken host tarafında 9000 çakışıyor. Port satırını
`"9002:9000"` olarak değiştirdik.

**Gözlem.**
- `docker ps` çıktısı: `0.0.0.0:9002->9000/tcp`. Yani host'un 9002 portu,
  container'ın 9000 portuna yönleniyor.
- Pipeline'ın MinIO'ya yazarken kullandığı adres
  (`spark.hadoop.fs.s3a.endpoint=http://minio:9000`) **hiç değişmedi** ve
  yazma başarılı oldu.

**Öğrenilen.** Port eşlemesi `"HOST:CONTAINER"` biçimindedir:
- **Sol taraf (host)** = kendi makinemizden `localhost:<port>` ile
  eriştiğimiz port. Çakışmalar burada olur; sadece bu tarafı değiştirmek
  yeterli.
- **Sağ taraf (container)** = uygulamanın container içinde dinlediği port.
  Bunu değiştirmek gerekmez.
- Container'lar birbirine **host port mapping üzerinden değil**, ortak
  `bigdata-net` ağı üzerinden `servis-adı:container-portu`
  (`minio:9000`) ile ulaşır. Bu yüzden host portunu 9000→9002 taşımak
  Spark→MinIO iletişimini etkilemedi; sadece bizim tarayıcıdan eriştiğimiz
  adres `localhost:9002` oldu (console hâlâ `localhost:9001`).

---

## b) Compose dosyalarındaki volume mount envanteri

Format: **kaynak → container yolu — amaç**. İki tür var: *bind mount*
(host'taki gerçek bir klasör) ve *named volume* (Docker'ın yönettiği kalıcı
disk alanı).

**Bind mount (host klasörü):**
- `..` → `/app` — repo kökünün tamamı; her Spark servisine (master, worker,
  thriftserver) `docker-compose-spark.yml`'deki `x-spark-volumes` anchor'ı
  ile bağlanır. `pipeline.py`, `data/` CSV'leri ve `reports/` çıktısı bu
  sayede container içinden `/app/...` olarak görünür (kopyalama gerekmez).
- `../` → `/app` — `docker-compose-dev.yml`'de aynı amaç; opsiyonel geliştirme
  container'ı için (bizim akışta kullanılmadı).

**Named volume (kalıcı Docker diski):**
- `hadoop_namenode` → `/hadoop/dfs/name` — NameNode metadata'sı (HDFS dosya
  sistemi ağacı, blok→dosya haritası). Silinirse HDFS "formatlanmış" sayılır.
- `hadoop_datanode` → `/hadoop/dfs/data` — DataNode'un tuttuğu gerçek HDFS
  blokları (Parquet verimizin fiziksel bloları burada).
- `minio_data` → `/data` — MinIO'nun S3 objelerini sakladığı yer
  (`olist-data` bucket'ı ve içindeki Parquet'ler).
- `superset_db` → `/var/lib/postgresql/data` — Superset'in metadata veritabanı
  (dashboard, chart, veritabanı bağlantı tanımları). Container silinse bile
  dashboard'lar bu volume'de kalır.

**Öğrenilen.** Container'ın kendi dosya sistemi geçicidir; container silinince
kaybolur. Kalıcı olması gereken her şey (HDFS blokları, MinIO objeleri,
Superset ayarları) named volume'lere yazılır. Kod ve veri gibi host'ta
düzenlediğimiz şeyler ise bind mount ile bağlanır.

---

## d) Container mimarisi: amd64 imajlar Apple Silicon (arm64) üzerinde

**Deney.** Kullandığımız imajların hangi CPU mimarisi için derlendiğini ve
makinemizin mimarisini karşılaştırdık:

```
Host (makine)                                   : arm64  (Apple Silicon)

bde2020/hadoop-namenode:...-hadoop3.2.1-java8   : linux/amd64
bde2020/spark-master:3.3.0-hadoop3.3            : linux/amd64
minio/minio:latest                              : linux/arm64
postgres:15-alpine                              : linux/arm64

Container içinden `uname -m` (namenode, spark-master) : x86_64
```

**Gözlem.** HDFS ve Spark için kullandığımız `bde2020/*` imajları yalnızca
`linux/amd64` için yayınlanmış. Makinemiz arm64 olduğu hâlde bu container'lar
içeride `x86_64` raporluyor — yani Docker Desktop bunları **Rosetta 2
emülasyonu** ile çalıştırıyor. MinIO ve Postgres ise native arm64 imaja sahip,
emülasyonsuz çalışıyor.

**Öğrenilen.**
- `bde2020/*` imajları eski ve multi-arch değil; bu proje için tek seçenek
  emülasyon. Emülasyon çalışır ama CPU-yoğun işlerde (örn. Spark job'ları)
  bir miktar yavaşlık ve ara sıra uyumluluk sürprizi getirebilir.
- Bir POC / ödev ortamı için bu **kabul edilebilir** — kurulum kolaylığı
  hız kaybından önemli.
- Üretimde tercih: mimariye **native** (arm64) ya da **multi-arch** imajlar
  (örn. resmi `apache/spark`, `apache/hadoop`) kullanmak; böylece emülasyon
  katmanı ve onun getirdiği belirsizlik ortadan kalkar.

---

## c) Spark warehouse dizinini değiştirmek

**Config nerede tanımlı?**
- `processing/pipeline.py`: `spark.sql.warehouse.dir`, `--warehouse-dir`
  parametresiyle geliyor (varsayılan `hdfs://namenode:9000/olist/warehouse`).
- `docker-compose-spark.yml`: Thrift server kendi oturumunu
  `spark.sql.warehouse.dir=/tmp/spark-warehouse` ile açıyor.

**İlk ipucu.** HDFS'e baktığımızda `/olist/warehouse` dizini **hiç
oluşmamıştı** — sadece `/olist/star` vardı. Yani varsayılan warehouse dizini
pipeline boyunca hiç kullanılmadı. Bunun nedenini deneyle netleştirdik.

**Deney.** `processing/warehouse_experiment.py` ile, warehouse dizinini yeni
bir yola (`/olist/warehouse_experiment`) çevirdik ve aynı satırları iki farklı
şekilde tablo olarak yazdık — tek değişken warehouse dizini:
- `exp_managed`  → `saveAsTable` (path **verilmeden**) = managed tablo
- `exp_external` → `saveAsTable` + `option("path", ...)` = external tablo
  (pipeline'ın star tablolarını yazdığı yöntemin aynısı)

Deneyi izole tuttuk (ayrı warehouse dizini + ayrı Derby metastore) ki canlı
`/olist/star` ve çalışan Superset bağlantısı bozulmasın.

**Gözlem** (`DESCRIBE FORMATTED` ile okunan fiziksel konumlar):

| Tablo | Tür | Fiziksel konum |
|-------|-----|----------------|
| `exp_managed` | MANAGED | `/olist/warehouse_experiment/exp_managed` — **yeni** warehouse dizininin altında |
| `exp_external` | EXTERNAL | `/olist/warehouse_experiment_external` — kendi path'inde; warehouse dizinini **yok saydı** |

HDFS UI'da doğrulandı: managed tablo yeni warehouse dizininde belirdi,
external tablo kendi path'inde; canlı `/olist/star` hiç değişmedi.

**Öğrenilen.**
- `spark.sql.warehouse.dir` **yalnızca managed tabloların** varsayılan
  konumunu belirler. `saveAsTable`'a açık bir `path` verildiğinde tablo
  **external** olur ve warehouse dizini devre dışı kalır.
- Bizim pipeline'daki tüm star tabloları external (`option("path")` ile).
  Bu yüzden warehouse dizinini değiştirmek onların yerini değiştirmez — ve
  bu yüzden `/olist/warehouse` dizini hiç oluşmadı.
- Tasarım tercihi olarak external tablo bilinçli: verinin adresi
  (`/olist/star/...`) config'e değil, bizim kararımıza bağlı; Thrift server
  ve MinIO da aynı sabit adrese bakıyor. Config sürüklenmesi veriyi
  "kaybettirmez".
- Deneyden sonra config **geri alındı**: pipeline.py'nin varsayılanı zaten
  hiç değiştirilmedi (deneyi ayrı bir script + ayrı warehouse diziniyle
  yaptık), deney dizinleri ve deney metastore'u temizlendi.
