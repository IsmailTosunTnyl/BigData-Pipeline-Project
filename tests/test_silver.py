"""pipeline/transform.py'deki SILVER_SQL dönüşümlerinin doğruluğunu, gerçek
Kaggle verisine ihtiyaç duymadan, küçük sentetik tablolarla doğrular.
"""
import pandas as pd

from pipeline.transform import SILVER_SQL


def test_geolocation_averages_by_zip_prefix(con):
    df = pd.DataFrame({
        "geolocation_zip_code_prefix": [1001, 1001, 2002],
        "geolocation_lat": [10.0, 12.0, 5.0],
        "geolocation_lng": [20.0, 22.0, 6.0],
        "geolocation_city": ["cityA", "cityA", "cityB"],
        "geolocation_state": ["SP", "SP", "RJ"],
    })
    con.register("bronze_geolocation", df)

    out = con.execute(SILVER_SQL["geolocation"]).fetchdf().set_index("zip_prefix")

    assert len(out) == 2
    assert out.loc[1001, "lat"] == 11.0
    assert out.loc[1001, "lng"] == 21.0
    assert out.loc[2002, "lat"] == 5.0


def test_reviews_keeps_only_latest_answer(con):
    df = pd.DataFrame({
        "review_id": ["r1", "r1"],
        "order_id": ["o1", "o1"],
        "review_score": [3, 5],
        "review_comment_title": [None, None],
        "review_comment_message": [None, None],
        "review_creation_date": pd.to_datetime(["2020-01-01", "2020-01-01"]),
        "review_answer_timestamp": pd.to_datetime(["2020-01-02", "2020-01-05"]),
    })
    con.register("bronze_reviews", df)

    out = con.execute(SILVER_SQL["reviews"]).fetchdf()

    assert len(out) == 1
    assert out.loc[0, "review_score"] == 5  # en güncel yanıt tutulmalı


def test_products_category_translation_and_fallback(con):
    translation = pd.DataFrame({
        "product_category_name": ["cama_mesa_banho"],
        "product_category_name_english": ["bed_bath_table"],
    })
    products = pd.DataFrame({
        "product_id": ["p1", "p2", "p3"],
        "product_category_name": ["cama_mesa_banho", "categoria_sem_traducao", None],
    })
    con.register("bronze_category_translation", translation)
    con.register("bronze_products", products)

    out = con.execute(SILVER_SQL["products"]).fetchdf().set_index("product_id")

    assert out.loc["p1", "category_en"] == "bed_bath_table"     # çeviri bulundu
    assert out.loc["p2", "category_en"] == "categoria_sem_traducao"  # çeviri yok -> orijinal isim
    assert out.loc["p3", "category_en"] == "unknown"            # kategori adı da yok


def test_orders_distinct_removes_exact_duplicates(con):
    df = pd.DataFrame({
        "order_id": ["o1", "o1", "o2"],
        "customer_id": ["c1", "c1", "c2"],
        "order_status": ["delivered", "delivered", "shipped"],
    })
    con.register("bronze_orders", df)

    out = con.execute(SILVER_SQL["orders"]).fetchdf()

    assert len(out) == 2
