# Sunum Metni — Olist Big Data Pipeline (~10 dakika)

Slaytlarla (`Olist_BigData_Pipeline_Sunum.pptx`) birebir eşleşir. Parantez içi
süreler yaklaşık konuşma süresidir, toplam ~10 dakikaya oturur.

---

### 1. Başlık (20 sn)
Merhaba, ben bugün Huawei Big Data ödevi kapsamında geliştirdiğim projeyi
sunacağım: Olist Big Data Pipeline. Brezilya'nın en büyük e-ticaret
platformu Olist'in gerçek verisiyle, ham CSV dosyalarından uçtan uca bir
analitik platform kurdum — Spark'tan başlayıp dbt, Airflow, Superset ve
hatta yerel bir yapay zeka modeline kadar uzanan bir zincir.

### 2. Veri Seti ve Problem (40 sn)
Kullandığım veri, 2016-2018 arası yaklaşık 100 bin gerçek siparişi kapsayan
9 ayrı CSV tablosu — toplamda 1,45 milyon satır. Sipariş, ürün, müşteri,
satıcı, ödeme, review ve coğrafi konum verisi var. Problem şuydu: bu veri
son derece dağınık ve temiz değildi — örneğin geolocation tablosunda aynı
posta kodu için binlerce tekrar eden ölçüm vardı. Amacım, bu ham veriyi iş
sorularına saniyeler içinde cevap verebilen düzenli bir yapıya dönüştürmekti.

### 3. Proje Kapsamı — 3 Faz (45 sn)
Ödev üç fazdan oluşuyordu. Faz 1'de veriyi Spark ile işleyip MinIO'ya
yazdım ve Superset'te basit grafikler oluşturdum. Faz 2'de veriyi
temizleyip, ETL yerine ELT yaklaşımını seçerek bir star schema kurdum ve 7
iş sorusunu yanıtladım. Faz 3 ise en kapsamlı kısımdı: Apache Airflow ile
tüm süreci otomatikleştirdim ve star schema'yı sıfırdan bir dbt projesine,
medallion mimarisiyle yeniden inşa ettim.

### 4. Uçtan Uca Mimari (50 sn)
Mimarinin genel akışı şöyle: Ham CSV'ler Spark tarafından okunup Parquet
formatında MinIO'ya yazılıyor — bu Bronze katmanı. Ardından dbt, bu veriyi
doğrudan okuyup DuckDB üzerinde Silver ve Gold katmanlarını inşa ediyor.
Son olarak hem Superset hem Streamlit arayüzüm hem de Airflow, aynı DuckDB
ambarına bağlanıyor. MinIO'yu HDFS yerine bilinçli olarak seçtim çünkü 8 GB
RAM'lik bir geliştirme ortamında çok daha hafif çalışıyor.

### 5. Medallion Mimarisi (50 sn)
Faz 3'ün kalbi bu mimari. Bronze katmanı ham verinin birebir kopyası —
hiçbir iş kuralı yok, bir şey ters giderse kaynağa dönmeden buradan
yeniden başlanabiliyor. Silver katmanında de-duplication ve tip düzeltmeleri
yapılıyor; örneğin geolocation tablosu 1 milyon satırdan 19 bine iniyor.
Gold katmanı star schema'nın kendisi — 5 dimension, 4 fact tablosu. Business
katmanı ise 7 iş sorusunun hazır cevabı, doğrudan Superset'in bağlandığı yer.

### 6. Star Schema (40 sn)
Burada iş sorularının fact ve dimension tablolarıyla nasıl eşleştiğini
görüyorsunuz. Örneğin aylık gelir sorusu fact_order_items ile dim_date'in
birleşiminden geliyor; eyalet bazlı teslimat süresi ise fact_orders ile
dim_customer'ın birleşiminden. Her sorgu en fazla bir-iki join ile
cevaplanabiliyor, çünkü tasarım baştan iş sorularının erişim örüntüsüne göre
kurgulandı.

### 7. Teknoloji Yığını (35 sn)
Kullandığım araçları dört grupta topladım: veri toplama tarafında Spark,
MinIO ve Kafka; dönüşüm tarafında dbt, DuckDB ve Airflow; görselleştirmede
Superset, Streamlit ve Plotly; ve son olarak zeka/otomasyon katmanında
yerel çalışan bir LLM (Ollama), scikit-learn ve GitHub Actions ile kurduğum
CI hattı.

### 8. dbt + Test Titizliği (45 sn)
Mühendislik kalitesine özellikle önem verdim. Toplamda 25 dbt modeli ve 37
otomatik test var — unique, not_null ve foreign key ilişkileri her
çalıştırmada doğrulanıyor. Bunun yanında Python tarafındaki dönüşüm
mantığını da 9 pytest testiyle, gerçek veriye ihtiyaç duymadan sentetik
tablolarla test ettim. Ve her push'ta bu testlerin otomatik çalıştığı bir
GitHub Actions CI hattı kurdum.

### 9. Apache Airflow Orkestrasyonu (45 sn)
Airflow tarafında dört adımlı bir DAG var: önce Spark ile veri çekiliyor,
sonra dbt ile 25 model inşa ediliyor, ardından 37 test çalıştırılıyor, son
olarak dashboard'lar yenileniyor. Bunu "airflow dags test" komutuyla
scheduler'sız uçtan uca çalıştırıp doğruladım — dört görev de başarıyla
tamamlandı. dbt_run ve dbt_test'i bilinçli olarak ayrı görevler yaptım,
çünkü bir build hatasıyla bir veri kalite hatası farklı anlamlar taşıyor.

### 10. İş Soruları — Gerçek Grafikler (40 sn)
Burada gördüğünüz grafikler mockup değil, gerçek DuckDB verisinden
üretildi. Sol tarafta aylık gelir trendini görüyorsunuz — 2017 sonunda
belirgin bir sıçrama var. Sağda ise kategori bazlı gelir dağılımı; sağlık
ve güzellik kategorisi açık ara önde.

### 11. Brezilya Choropleth Haritaları (45 sn)
Bu iki harita da gerçek veriyle üretildi. Soldaki eyalet bazlı geliri
gösteriyor — São Paulo en koyu, beklendiği gibi en yüksek gelire sahip.
Sağdaki ise ortalama teslimat süresini gösteriyor ve çok çarpıcı bir örüntü
var: Amazon bölgesindeki kuzey eyaletleri koyu kırmızı, yani teslimat çok
daha uzun sürüyor — bu, ileride bahsedeceğim tahmin modelimde de aynen
karşımıza çıkıyor.

### 12. Ek Özellikler (60 sn)
Zorunlu kapsamın ötesinde üç özellik daha ekledim. Birincisi, Kafka ve
Spark Structured Streaming ile geçmiş siparişleri gerçek zamanlıymış gibi
simüle eden bir akış. İkincisi, yerel bir LLM ile hem doğal dilden SQL
üreten akıllı bir sorgu arayüzü hem de düşük puanlı review yorumlarını
otomatik olarak şikayet temalarına ayıran bir analiz — hiçbir veri
internete çıkmıyor. Üçüncüsü ise scikit-learn ile eğittiğim bir teslimat
gecikmesi tahmin modeli: Amazon bölgesine giden bir sipariş yüzde 97
gecikme riski taşırken, aynı eyalet içi bir teslimat yüzde 50'de kalıyor.

### 13. Mühendislik Zorlukları (40 sn)
Süreçte gerçek zorluklarla karşılaştım ve bunları şeffaf şekilde
belgeledim. Birincisi Python sürüm uyumsuzluğu: dbt, bilgisayarımdaki en
güncel Python sürümüyle çalışmıyordu; çözüm olarak her araç için ayrı bir
sanal ortam kurdum. İkincisi taşınabilirlik: ilk başta sabit bir dosya yolu
kullanmıştım, bu başka bir bilgisayarda ve otomatik testlerde çalışmıyordu —
göreceli bir yola geçip, gerektiğinde dışarıdan değiştirilebilir hale
getirdim. Üçüncüsü, kullandığım veritabanı aynı anda hem yazmaya hem
okumaya izin vermiyordu; görselleştirme aracının veriyi sadece okuyacağını
belirterek çözdüm. Son olarak, Spark'ın buluta yazmasını sağlayan bağlantı
kütüphanesinin sürümünü, Spark'ın kendi sürümüyle birebir eşleştirmem
gerekti.

### 14. Rakamlarla Özet (30 sn)
Özetle: 1,45 milyon ham satır, 25 dbt modeli, 37 dbt testi, 9 pytest testi,
MinIO'ya yazılan 54 megabayt gerçek veri, 5 Superset grafiği, 0.70 ROC-AUC
değerine sahip bir tahmin modeli ve şeffafça belgelenmiş 4 mühendislik
zorluğu.

### 15. Kapanış (15 sn)
Bu kadar. Projenin tüm kodu GitHub'daki fork'umda, pull request olarak
açık durumda. Sorularınızı dinlerim, teşekkür ederim.

---

**Toplam tahmini süre: ~9,5–10 dakika.** Zamanın kısalması gerekirse ilk
çıkarılacak yer 12. slayt (Ek Özellikler) — zorunlu kapsamın dışında,
bonus niteliğinde.
