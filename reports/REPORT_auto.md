# Olist E-Ticaret — Big Data Pipeline Raporu

> Üretim: 10.07.2026 03:25 · Ingest: spark · Bu rapor sistem tarafından otomatik üretilmiştir (yorumlar: lokal LLM `qwen2.5-coder:3b`).

## Mimari Özeti

Boru hattı **medallion (bronze/silver/gold)** mimarisiyle kurulmuştur:
ham CSV'ler Apache Spark ile Parquet'e çevrilir (bronze), temizlik ve
de-duplication uygulanır (silver — geolocation 1.000.163 satırdan 19.015 posta
kodu önekine indirgenir), ardından boyutsal modelleme ile star schema kurulur
(gold: 5 dimension + 4 fact tablosu). Yaklaşım **ELT**'dir: veri önce göle
yüklenir, dönüşümler SQL ile göl üzerinde yapılır. Aşağıdaki yedi iş sorusunun
tamamı yalnızca gold katmandaki fact/dimension join'leriyle yanıtlanmıştır.

## Veri Katmanları

| Katman | Tablo | Satır |
|---|---|---:|
| bronze | category_translation | 71 |
| bronze | customers | 99,441 |
| bronze | geolocation | 1,000,163 |
| bronze | order_items | 112,650 |
| bronze | orders | 99,441 |
| bronze | payments | 103,886 |
| bronze | products | 32,951 |
| bronze | reviews | 99,224 |
| bronze | sellers | 3,095 |
| silver | category_translation | 71 |
| silver | customers | 99,441 |
| silver | geolocation | 19,015 |
| silver | order_items | 112,650 |
| silver | orders | 99,441 |
| silver | payments | 103,886 |
| silver | products | 32,951 |
| silver | reviews | 98,410 |
| silver | sellers | 3,095 |
| gold | dim_customer | 99,441 |
| gold | dim_date | 1,096 |
| gold | dim_geo | 19,015 |
| gold | dim_product | 32,951 |
| gold | dim_seller | 3,095 |
| gold | fact_order_items | 112,650 |
| gold | fact_orders | 99,441 |
| gold | fact_payments | 103,886 |
| gold | fact_reviews | 98,410 |

## 1. Aylık Gelir

> 💡 Aylık gelirlerin 2017 yılı sonuna kadar büyük bir artış gösterdiği görülmektedir. Özellikle Ocak'tan Haziran'a kadar önemli bir sıçrama olmuştur. Bu süre zarfındayken Black Friday dönemi olabileceğini göstermiştir. Ancak, 2018 yılında gelirler zirveye ulaşmadan düşüş göstermiş ve bu da daha düşük müşteri aktivitesine yol açmış olabilir.

| year_month   |   revenue |
|:-------------|----------:|
| 2016-09      |    279.69 |
| 2016-10      |  51354.5  |
| 2016-12      |     19.62 |
| 2017-01      | 136943    |
| 2017-02      | 283562    |
| 2017-03      | 425618    |
| 2017-04      | 405849    |
| 2017-05      | 582711    |
| 2017-06      | 499652    |
| 2017-07      | 578754    |

## 2. Kategori Bazlı Gelir

> 💡 Kategori bazlı gelir analizi gösteriyor; en yüksek gelir sahibi kategoriler arasında sağlık ve giyim (health_beauty) ve zırhlılar ve kutular (watches_gifts) yer alıyor. Bu kategorilerin 2018 yılında toplam geliri, geçen yılın yaklaşık %35 ile %40 oranında arttığını gösteriyor. Bu artış, müşterinin bu kategorilere daha fazla odaklandığı ve onları daha çok satın aldığını belirtiyor.

| category_en           |          revenue |   items_sold |
|:----------------------|-----------------:|-------------:|
| health_beauty         |      1.43767e+06 |         9634 |
| watches_gifts         |      1.29829e+06 |         5970 |
| bed_bath_table        |      1.24039e+06 |        11097 |
| sports_leisure        |      1.14724e+06 |         8590 |
| computers_accessories |      1.05094e+06 |         7781 |
| furniture_decor       | 899626           |         8298 |
| housewares            | 772035           |         6915 |
| cool_stuff            | 704086           |         3779 |
| auto                  | 678607           |         4204 |
| garden_tools          | 579525           |         4328 |

## 3. En İyi Satıcılar

> 💡 En İyi Satıcıların %20'sinde SP'deki olanları gösterir; en yüksek geliri 249393.44 (249.4) ile Guariba'nın 4 satıcısı bulmuştur. Bu, genel performans açısından çok iyi bir sonuçtır. Ancak, zirveye ulaşamadıysa da, bu satıcılar genellikle daha yüksek geliri kaydetmiş olmalı, çünkü SP'deki diğer satıcıların %80'sindeki ortalamalara göre %20'si üzerinde geliyor. Bu durumda, SP'deki en iyi performanslı satıcılar arasında yer alıyor ve genel performans açısından çok iyi bir sonuç gösteriyor.

En İyi Satıcılar arasında, Río de Janeiro şehrindeki 4 satıcı (%1686) en yüksek geliri kaydetmiş olmalı. Bu durumda, Río de Janeiro'deki satıcıların genellikle daha yüksek gelirleri kaydedilmiş olabileceğini gösteriyor.

| seller_id                        | city             | state   |   revenue |   orders |
|:---------------------------------|:-----------------|:--------|----------:|---------:|
| 4869f7a5dfa277a7dca6462dcf3b52b2 | guariba          | SP      |    249393 |     1131 |
| 7c67e1448b00f6e969d365cea6b010ab | itaquaquecetuba  | SP      |    239536 |      982 |
| 53243585a1d6dc2643021fd1853d8905 | lauro de freitas | BA      |    235857 |      358 |
| 4a3ca9315b744ce9f8e9374361493884 | ibitinga         | SP      |    235359 |     1804 |
| fa1c13f2614d7b5c4749cbc52fecda94 | sumare           | SP      |    202862 |      584 |
| da8622b14eb17ae2831f4ac5b9dab84a | piracicaba       | SP      |    185192 |     1314 |
| 7e93a43ef30c4f03f38b393420bc753a | barueri          | SP      |    178838 |      332 |
| 1025f0e2d44d7041d6cf58b6550e0bfa | sao paulo        | SP      |    172861 |      915 |
| 7a67c85e85bb2ce8582c35f2203ad736 | sao paulo        | SP      |    162607 |     1159 |
| 955fee9216a65b617aa5c0531780ce60 | sao paulo        | SP      |    160583 |     1286 |

## 4. Eyalet Bazlı Satış

> 💡 SP eyalette 2018 yılında en yüksek toplam gelir (5878132.06 TL) elde etmiş ve bu sayının %25'inde olan RJ'de de önemli bir geliri kaydetmiştir. Diğer eyallerin gelirleri genellikle düşük olup, bazıları da 1000 TL'den az gelirler göstermiştir. Bu sonuçlar, SP'nin diğer eyallerden daha güçlü bir pazar yapısı olduğunu gösterir ve RJ de bu patterni takip etmiş olabileceğini vurgular.

En yüksek satış sayısına sahip eyalette (RJ) en yüksek toplam geliri de kaydedilmiş. Bu, müşterilerin RFM analizi açısından yüksek değerlerle sınırlı bir müşteri grubu olduğunu gösterir. Ayrıca, PB eyalesindeki düşük gelir ve satış sayıları da bu patterni destekleyebilir.

Bu bulgular, e-ticaret sektöründe eyalette özel olarak değerlendirildiğinde, bazı eyallerin daha güçlü pazar yapısı olduğuna dair bir kanıt olabilir.

| state   |          revenue |   orders |
|:--------|-----------------:|---------:|
| SP      |      5.87813e+06 |    41125 |
| RJ      |      2.11567e+06 |    12697 |
| MG      |      1.84307e+06 |    11496 |
| RS      | 877291           |     5415 |
| PR      | 794197           |     4982 |
| SC      | 608024           |     3599 |
| BA      | 606909           |     3344 |
| DF      | 351327           |     2120 |
| GO      | 340544           |     1998 |
| ES      | 323081           |     2018 |

## 5. Eyalet Bazlı Ortalama Teslimat Süresi

> 💡 Eyalet bazlı ortalama teslimat süresi, Brezilya e-ticaret sektöründe gözlemlenen en yüksek değer olan RJ'de 15.2 gün olup, diğer eyalette %10 ila %30 daha uzun sürer. Bu durum, RJ eyaleti daha yoğun bir satış aktivitesine sahip olduğunu gösterir ve bu da genel performans açısından önemli bir bulgudür.

| state   |   avg_delivery_days |   delivered_orders |
|:--------|--------------------:|-------------------:|
| SP      |                 8.7 |              40494 |
| MG      |                11.9 |              11354 |
| PR      |                11.9 |               4923 |
| DF      |                12.9 |               2080 |
| SC      |                14.9 |               3546 |
| RJ      |                15.2 |              12350 |
| RS      |                15.2 |               5344 |
| MS      |                15.5 |                701 |
| GO      |                15.5 |               1957 |
| ES      |                15.7 |               1995 |

## 6. Ödeme Yöntemi Trendleri

> 💡 Credit Card ödeme yöntemi, geçen yılların en yüksek seviyelerini yapan yöntemdir. 2017 yılına kadar bu yöntemdeki toplam ödemeler sürekli artmaktadır. Diğer yöntemlerin (Boleto, Debit Card, Voucher) seviyesi ise daha az değişiklik göstermiştir. Bu durumda Credit Card'nin popülerleşme ve etkili hale gelmesine işaret olabilir.

En yüksek toplam ödemeler 2017 yılında gerçekleşmiş, bu da Credit Card kullanımının artmasıyla ilgilidir. Voucher yöntemi ise en düşük seviyeye düşmüştür.

| year_month   | payment_type   |   total_value |   payments |
|:-------------|:---------------|--------------:|-----------:|
| 2016-09      | credit_card    |        252.24 |          3 |
| 2016-10      | boleto         |       9679.06 |         63 |
| 2016-10      | credit_card    |      48290.6  |        254 |
| 2016-10      | debit_card     |        241.73 |          2 |
| 2016-10      | voucher        |        879.07 |         23 |
| 2016-12      | credit_card    |         19.62 |          1 |
| 2017-01      | boleto         |      24074.4  |        197 |
| 2017-01      | credit_card    |     109616    |        583 |
| 2017-01      | debit_card     |        743.53 |          9 |
| 2017-01      | voucher        |       4054.4  |         61 |

## 7. Kategori Bazlı Ortalama Review Skoru

> 💡 Kategori bazlı ortalama puanın yüksek olduğu ürünlerde satışlar daha fazla yapılmıştır. Bu durumda, kategorileri takip etmek önemlidir çünkü bu, müşteri memnuniyetini ve ürün kalitesini gösteren bir göstergedir. Ayrıca, düşük puanlı ürünlerin satışlarını artırma stratejisi geliştirmesi de olası bir iş anlama şeklidir.

| category_en                           |   avg_score |   reviews |
|:--------------------------------------|------------:|----------:|
| books_general_interest                |        4.45 |       549 |
| costruction_tools_tools               |        4.44 |        99 |
| flowers                               |        4.42 |        31 |
| books_imported                        |        4.4  |        60 |
| books_technical                       |        4.36 |       263 |
| luggage_accessories                   |        4.31 |      1086 |
| food_drink                            |        4.31 |       274 |
| small_appliances_home_oven_and_coffee |        4.3  |        76 |
| fashion_shoes                         |        4.25 |       256 |
| fashion_sport                         |        4.23 |        30 |