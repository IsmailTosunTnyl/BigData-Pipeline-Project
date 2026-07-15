"""pipeline/delivery_model.py'nin sklearn pipeline mekaniğini, gerçek
gold/ verisine ihtiyaç duymadan, küçük sentetik bir eğitim seti üzerinden
doğrular (özellik dönüşümü + tahmin arayüzü doğru çalışıyor mu).
"""
import pandas as pd

from pipeline.delivery_model import CATEGORICAL, NUMERIC, _build_pipeline, predict_late_probability


def _toy_training_frame(n: int = 40) -> pd.DataFrame:
    states = (["SP", "RJ", "MG", "RR"] * n)[:n]
    categories = (["bed_bath_table", "electronics"] * n)[:n]
    months = (list(range(1, 13)) * n)[:n]
    weekdays = (list(range(7)) * n)[:n]
    return pd.DataFrame({
        "customer_state": states,
        "seller_state": states[::-1],
        "category_en": categories,
        "n_items": (list(range(1, 3)) * n)[:n],
        "total_price": [50.0 + i for i in range(n)],
        "total_freight": [10.0 + i * 0.5 for i in range(n)],
        "avg_weight_g": [500.0] * n,
        "estimated_days": (list(range(10, 30)) * n)[:n],
        "month": months,
        "day_of_week": weekdays,
        "is_late": (list(range(2)) * n)[:n],
    })


def test_pipeline_trains_and_predicts_probability_in_range():
    df = _toy_training_frame()
    pipe = _build_pipeline()
    pipe.fit(df[CATEGORICAL + NUMERIC], df["is_late"])

    proba = predict_late_probability(pipe, {
        "customer_state": "SP", "seller_state": "RJ", "category_en": "electronics",
        "n_items": 1, "total_price": 100.0, "total_freight": 20.0,
        "avg_weight_g": 500.0, "estimated_days": 15, "month": 6, "day_of_week": 2,
    })

    assert 0.0 <= proba <= 1.0


def test_predict_handles_unseen_category_gracefully():
    """OneHotEncoder(handle_unknown='ignore') sayesinde eğitimde görülmemiş
    bir kategori/eyalet geldiğinde hata fırlatmamalı."""
    df = _toy_training_frame()
    pipe = _build_pipeline()
    pipe.fit(df[CATEGORICAL + NUMERIC], df["is_late"])

    proba = predict_late_probability(pipe, {
        "customer_state": "AC", "seller_state": "AP", "category_en": "never_seen_category",
        "n_items": 1, "total_price": 100.0, "total_freight": 20.0,
        "avg_weight_g": 500.0, "estimated_days": 15, "month": 6, "day_of_week": 2,
    })

    assert 0.0 <= proba <= 1.0
