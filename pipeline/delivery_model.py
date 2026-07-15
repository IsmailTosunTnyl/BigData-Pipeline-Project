"""Teslimat gecikmesi tahmin modeli.

Hedef: bir siparişin, satıcının/Olist'in verdiği tahmini teslimat süresinden
(estimated_days) daha geç ulaşıp ulaşmayacağı (is_late). Bu tanım, sipariş
anında zaten bilinen bilgilerden (fiyat, kargo ücreti, kategori, eyaletler,
tahmini gün, satın alma tarihi) kurulduğu için veri sızıntısı içermez —
gerçek teslimat süresi (delivery_days) özellik olarak KULLANILMAZ, yalnızca
etiketi üretmek için kullanılır.

Model: LogisticRegression (class_weight="balanced", çünkü sınıf oranı
~%93/%7 — dengesiz). Basit ve yorumlanabilir olması tercih edildi; star
schema üzerinde bir "gecikme riski" göstergesi kurmak amaç, en yüksek
skoru zorlamak değil.
"""
from __future__ import annotations

import duckdb
import joblib
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import classification_report, roc_auc_score
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

from pipeline.config import GOLD_DIR, MODELS_DIR

MODEL_PATH = MODELS_DIR / "delivery_delay_model.joblib"

CATEGORICAL = ["customer_state", "seller_state", "category_en"]
NUMERIC = ["n_items", "total_price", "total_freight", "avg_weight_g",
           "estimated_days", "month", "day_of_week"]


def build_training_frame() -> pd.DataFrame:
    """Gold katmanından sipariş bazlı özellik + etiket tablosunu kurar."""
    con = duckdb.connect()
    orders = str(GOLD_DIR / "fact_orders.parquet")
    items = str(GOLD_DIR / "fact_order_items.parquet")
    customers = str(GOLD_DIR / "dim_customer.parquet")
    sellers = str(GOLD_DIR / "dim_seller.parquet")
    products = str(GOLD_DIR / "dim_product.parquet")
    dates = str(GOLD_DIR / "dim_date.parquet")

    sql = f"""
        with order_items_agg as (
            select
                foi.order_id,
                count(*) as n_items,
                sum(foi.price) as total_price,
                sum(foi.freight_value) as total_freight,
                avg(p.product_weight_g) as avg_weight_g,
                mode(p.category_en) as category_en,
                mode(s.state) as seller_state
            from read_parquet('{items}') foi
            join read_parquet('{products}') p on foi.product_id = p.product_id
            join read_parquet('{sellers}') s on foi.seller_id = s.seller_id
            group by foi.order_id
        )
        select
            c.state as customer_state, oi.seller_state, oi.category_en,
            oi.n_items, oi.total_price, oi.total_freight, oi.avg_weight_g,
            fo.estimated_days, d.month, d.day_of_week,
            case when fo.delivery_days > fo.estimated_days then 1 else 0 end as is_late
        from read_parquet('{orders}') fo
        join read_parquet('{customers}') c on fo.customer_id = c.customer_id
        join read_parquet('{dates}') d on fo.purchase_date_key = d.date_key
        join order_items_agg oi on fo.order_id = oi.order_id
        where fo.order_status = 'delivered'
          and fo.delivery_days is not null and fo.estimated_days is not null
    """
    return con.execute(sql).fetchdf()


def _build_pipeline() -> Pipeline:
    pre = ColumnTransformer([
        ("cat", OneHotEncoder(handle_unknown="ignore"), CATEGORICAL),
        ("num", Pipeline([
            ("impute", SimpleImputer(strategy="median")),
            ("scale", StandardScaler()),
        ]), NUMERIC),
    ])
    return Pipeline([
        ("pre", pre),
        ("clf", LogisticRegression(class_weight="balanced", max_iter=1000)),
    ])


def train() -> dict:
    """Modeli eğitir, diske kaydeder, metrikleri döner."""
    df = build_training_frame()
    X, y = df[CATEGORICAL + NUMERIC], df["is_late"]
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42, stratify=y,
    )

    pipe = _build_pipeline()
    pipe.fit(X_train, y_train)

    proba = pipe.predict_proba(X_test)[:, 1]
    pred = pipe.predict(X_test)
    metrics = {
        "n_train": len(X_train),
        "n_test": len(X_test),
        "late_rate": float(y.mean()),
        "roc_auc": float(roc_auc_score(y_test, proba)),
        "report": classification_report(y_test, pred, digits=3),
    }

    MODELS_DIR.mkdir(parents=True, exist_ok=True)
    joblib.dump(pipe, MODEL_PATH)
    return metrics


def load_or_train() -> Pipeline:
    if MODEL_PATH.exists():
        return joblib.load(MODEL_PATH)
    train()
    return joblib.load(MODEL_PATH)


def predict_late_probability(pipe: Pipeline, features: dict) -> float:
    """Tek bir sipariş için gecikme olasılığını (0-1) döner."""
    row = pd.DataFrame([{k: features.get(k) for k in CATEGORICAL + NUMERIC}])
    return float(pipe.predict_proba(row)[0, 1])


def category_options() -> list[str]:
    con = duckdb.connect()
    return sorted(
        con.execute(
            f"select distinct category_en from read_parquet('{GOLD_DIR / 'dim_product.parquet'}') "
            "where category_en is not null"
        ).fetchdf()["category_en"].tolist()
    )


def state_options() -> list[str]:
    con = duckdb.connect()
    return sorted(
        con.execute(
            f"select distinct state from read_parquet('{GOLD_DIR / 'dim_customer.parquet'}') "
            "where state is not null"
        ).fetchdf()["state"].tolist()
    )
