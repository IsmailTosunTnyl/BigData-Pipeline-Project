# Sunum Metni (Teknik) — Olist Big Data Pipeline (max ~10 dakika)

Güncel 16 slaytlık `Olist_BigData_Pipeline_Sunum.pptx` ile birebir eşleşir.
Daha genel/erişilebilir bir versiyon için `sunum_metni.md`'ye bakın — bu metin
teknik bir jüri/değerlendirici için terim ve gerekçe yoğunluğu artırılmış
versiyondur.

---

### 1. Başlık (15 sn)
Sunacağım proje Olist Big Data Pipeline: Olist e-ticaret verisi üzerine
kurulmuş, medallion mimarisi, dbt, Airflow ve bağımsız bir FastAPI
mikroservisiyle tamamlanmış uçtan uca bir veri mühendisliği hattı.

### 2. Veri Seti ve Problem (30 sn)
Kaynak veri 9 normalize CSV tablosu, toplam 1,45 milyon satır. Ham veride
somut kalite sorunları vardı: `geolocation` tablosunda aynı `zip_prefix`
için binlerce tekrarlı lat/lng ölçümü, `reviews` tablosunda `review_id`
bazında çoklanmış kayıtlar. Bunları sırasıyla `zip_prefix` bazında
`GROUP BY + AVG` ile ve `review_answer_timestamp`'e göre
`ROW_NUMBER() OVER (PARTITION BY review_id ...)` ile tekilleştirdim.

### 3. Proje Kapsamı — 3 Faz (35 sn)
Faz 1 salt ingest ve görselleştirme. Faz 2'de ETL yerine **ELT** yaklaşımını
seçtim — dönüşüm mantığını ayrı bir transform servisi yerine hedef motorun
(DuckDB) kendi SQL katmanında çalıştırdım; bu, versiyonlanabilir ve test
edilebilir bir transform katmanı sağlıyor. Faz 3'te bu mantığı sıfırdan bir
dbt projesine, Airflow orkestrasyonuyla birlikte taşıdım.

### 4. Uçtan Uca Mimari (45 sn)
Spark, CSV'leri okuyup Parquet'e yazıyor — Bronze katmanı bu. MinIO'yu HDFS
yerine seçtim çünkü NameNode/DataNode ikilisine kıyasla tek container'la
S3A protokolüyle çalışıyor; bunun için `hadoop-aws:3.4.2` paketini Spark'ın
bündle ettiği Hadoop istemci sürümüyle **birebir** eşleştirmem gerekti —
aksi halde `NoSuchMethodError` sınıf yolu çakışması alırsınız. dbt, bu
Bronze Parquet'i `read_parquet` ile external source olarak okuyup DuckDB
üzerinde Silver ve Gold katmanlarını materialize ediyor.

### 5. Medallion Mimarisi (45 sn)
Bronze hiçbir iş kuralı içermiyor — yalnızca format dönüşümü. Silver
katmanı de-duplication ve tip normalizasyonu yapıyor; her tablonun primary
key'i dbt'nin `unique`/`not_null` testleriyle garanti altında. Gold
katmanı star schema — 5 dimension, 4 fact, **farklı grain'lerde**: sipariş
kalemi, sipariş, ödeme, review. Business katmanı bunun üstünde ince bir
view katmanı, Superset'in doğrudan bağlandığı yüzey.

### 6. Star Schema (35 sn)
Dikkat çekici bir nokta: review skorunu ürün kategorisiyle ilişkilendirmek
için `fact_reviews`'in `product_id`'ye doğrudan foreign key'i yok — review
sipariş seviyesinde tutuluyor. Bu yüzden `fact_order_items`'ı bir **bridge
tablo** olarak kullanıyorum; buna fact-to-fact join deniyor, star
schema'da nadir olmayan bir örüntü.

### 7. Teknoloji Yığını (20 sn)
Araçları dört katmanda topladım — ingest, dönüşüm, görselleştirme, zeka ve
otomasyon. Detaya girmeden geçiyorum, tamamı slaytta.

### 8. dbt + Test Titizliği (45 sn)
25 model, 37 test. Asıl vurgulamak istediğim, Python tarafının da test
edilmesi: `pipeline/transform.py`'deki `SILVER_SQL`/`GOLD_SQL`
sözlüklerini, gerçek Kaggle verisine ihtiyaç duymadan, in-memory DuckDB'ye
`con.register()` ile bağlanan küçük pandas DataFrame'lerle test ettim — 9
pytest testi. GitHub Actions'da hem bunlar hem de gerçek `dbt run`/`dbt
test`, tutarlı foreign key'lere sahip sentetik bronze fixture'larla, her
push'ta otomatik çalışıyor.

### 9. Apache Airflow Orkestrasyonu (40 sn)
DAG dört görevden oluşuyor; üç tanesi `BashOperator`, son görev
`PythonOperator` — çünkü o yalnızca bir JSON meta dosyası yazıp Superset
health-check yapıyor, bir alt-süreç başlatmanın getirisi yok. `dbt_run` ve
`dbt_test`'i kasıtlı ayrı görevler yaptım: biri build hatası, diğeri veri
kalite hatası — farklı failure semantics. `airflow dags test` ile
scheduler'sız çalıştırıp 4/4 SUCCESS aldım.

### 10. FastAPI Mikroservisi (40 sn)
Teslimat gecikmesi modelini yalnızca Streamlit'e gömmek yerine bağımsız bir
servise çıkardım. Pydantic şemaları hem input validation hem otomatik
OpenAPI/Swagger sağlıyor — geçersiz eyalet kodu net bir mesajla 422
dönüyor. Docker imajında `HEALTHCHECK` var, `data/lake` volume olarak
mount ediliyor — yani model dosyası imaja gömülü değil, host'ta persist
ediyor ve Streamlit'le **aynı** `.joblib` dosyasını paylaşıyor: tek model
kaynağı, iki bağımsız istemci.

### 11. İş Soruları — Gerçek Grafikler (25 sn)
Bu grafikler mockup değil, gerçek DuckDB sorgularından üretildi. Aylık
gelirde 2017 Kasım'da, Black Friday dönemine denk gelen belirgin bir
sıçrama var.

### 12. Brezilya Haritaları (35 sn)
Bu haritaları üretirken gerçek bir mühendislik hatasıyla karşılaştım:
ilk kullandığım resmi IBGE geojson kaynağı ters halka yönüyle (winding
order) geliyordu — RFC 7946'nın beklediği counter-clockwise exterior ring
kuralına uymuyordu — bu yüzden Plotly'nin d3 tabanlı render motoru
poligonların neredeyse tamamını dolduramıyordu, yalnızca bir eyalet şans
eseri doğru render oluyordu. Yaygın kullanılan, doğru yönde bir geojson
kaynağına geçerek çözdüm.

### 13. Ek Özellikler (45 sn)
Zorunlu kapsamın ötesinde üç şey ekledim: Kafka + Spark Structured
Streaming ile gerçek zamanlı simülasyon; Ollama üzerinden çalışan yerel
bir LLM — hem doğal dilden SQL üretimi hem düşük puanlı Portekizce review
yorumlarını Türkçe şikayet temalarına özetleyen bir pipeline (burada 3B
parametreli küçük modelin dil karıştırdığını gördüm, İngilizce
ara-çıkarım + ayrı çeviri adımına bölerek stabilize ettim); ve
`class_weight="balanced"` ile eğitilmiş lojistik regresyon tabanlı
teslimat tahmini.

### 14. Mühendislik Zorlukları (40 sn)
Dört zorluk yaşadım. Birincisi Python sürüm uyumsuzluğu: dbt, bilgisayarımdaki
en güncel Python sürümüyle çalışmıyordu; çözüm olarak her araç için ayrı bir
sanal ortam kurdum. İkincisi taşınabilirlik: ilk başta sabit bir dosya yolu
kullanmıştım, bu başka bir bilgisayarda ve otomatik testlerde çalışmıyordu —
göreceli bir yola geçip, gerektiğinde dışarıdan değiştirilebilir hale
getirdim. Üçüncüsü, kullandığım veritabanı aynı anda hem yazmaya hem
okumaya izin vermiyordu; görselleştirme aracının veriyi sadece okuyacağını
belirterek çözdüm. Son olarak, Spark'ın buluta yazmasını sağlayan bağlantı
kütüphanesinin sürümünü, Spark'ın kendi sürümüyle birebir eşleştirmem
gerekti.

### 15. Rakamlarla Özet (20 sn)
Özetle: 1,45 milyon satır, 25 dbt modeli, 37 dbt testi, 9 pytest testi,
0.70 ROC-AUC, 3 REST API endpoint.

### 16. Kapanış (10 sn)
Kod GitHub'daki fork'umda, PR olarak açık. Teşekkür ederim, sorularınızı
dinlerim.

---

**Toplam tahmini süre: ~9,3 dakika** (16 slayt, ortalama slayt başına ~35
sn). Süre taşarsa ilk kısaltılacak yer 14. slayt (Zorluklar) — dördüncü
maddeyi (Spark/MinIO jar uyumu) atlayıp üçe indirebilirsin.
