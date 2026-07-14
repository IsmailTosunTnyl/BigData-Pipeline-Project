"""CI için minik, referans-tutarlı bronze Parquet fixture'ları üretir.

Gerçek Kaggle verisini indirmeden (CI'da kimlik bilgisi gerektirir ve
yavaştır), dbt'nin GERÇEK dosya-okuma yolunu (sources.yml -> read_parquet)
uçtan uca test edebilmesi için 9 bronze tablosunu, aralarındaki foreign
key'ler tutarlı olacak şekilde üretir.

Kullanım:
    python scripts/generate_ci_fixtures.py <hedef_dizin>
"""
from __future__ import annotations

import sys
from pathlib import Path

import duckdb
import pandas as pd


def _write(con: duckdb.DuckDBPyConnection, out_dir: Path, name: str, df: pd.DataFrame) -> None:
    d = out_dir / name
    d.mkdir(parents=True, exist_ok=True)
    con.register("tmp_df", df)
    con.execute(f"COPY tmp_df TO '{d / 'part-0.parquet'}' (FORMAT PARQUET)")
    con.unregister("tmp_df")
    print(f"  {name:<22} {len(df):>4} satır -> {d}")


def main(out_dir: Path) -> None:
    con = duckdb.connect()

    customers = pd.DataFrame({
        "customer_id": [f"c{i}" for i in range(1, 7)],
        "customer_unique_id": [f"cu{i}" for i in range(1, 7)],
        "customer_zip_code_prefix": [1001, 1002, 2001, 2002, 3001, 3002],
        "customer_city": ["sao paulo", "sao paulo", "rio de janeiro",
                          "rio de janeiro", "belo horizonte", "belo horizonte"],
        "customer_state": ["SP", "SP", "RJ", "RJ", "MG", "MG"],
    })

    sellers = pd.DataFrame({
        "seller_id": [f"s{i}" for i in range(1, 5)],
        "seller_zip_code_prefix": [1001, 2001, 3001, 4001],
        "seller_city": ["sao paulo", "rio de janeiro", "belo horizonte", "curitiba"],
        "seller_state": ["SP", "RJ", "MG", "PR"],
    })

    category_translation = pd.DataFrame({
        "product_category_name": ["cama_mesa_banho", "eletronicos"],
        "product_category_name_english": ["bed_bath_table", "electronics"],
    })

    products = pd.DataFrame({
        "product_id": [f"p{i}" for i in range(1, 9)],
        "product_category_name": (["cama_mesa_banho", "eletronicos", "brinquedos", None] * 2),
        "product_name_lenght": [40] * 8,
        "product_description_lenght": [200] * 8,
        "product_photos_qty": [2] * 8,
        "product_weight_g": [500, 1200, 300, 800] * 2,
        "product_length_cm": [20] * 8,
        "product_height_cm": [10] * 8,
        "product_width_cm": [15] * 8,
    })

    order_ids = [f"o{i}" for i in range(1, 11)]
    purchase_dates = pd.date_range("2018-01-01", periods=10, freq="10D")
    orders = pd.DataFrame({
        "order_id": order_ids,
        "customer_id": [customers["customer_id"][i % 6] for i in range(10)],
        "order_status": (["delivered"] * 8 + ["shipped", "canceled"]),
        "order_purchase_timestamp": purchase_dates,
        "order_approved_at": purchase_dates + pd.Timedelta(hours=2),
        "order_delivered_carrier_date": purchase_dates + pd.Timedelta(days=2),
        "order_delivered_customer_date": [
            d + pd.Timedelta(days=7) if i < 8 else pd.NaT
            for i, d in enumerate(purchase_dates)
        ],
        "order_estimated_delivery_date": purchase_dates + pd.Timedelta(days=15),
    })

    order_items = pd.DataFrame({
        "order_id": [order_ids[i % 10] for i in range(15)],
        "order_item_id": [1] * 15,
        "product_id": [products["product_id"][i % 8] for i in range(15)],
        "seller_id": [sellers["seller_id"][i % 4] for i in range(15)],
        "shipping_limit_date": pd.date_range("2018-01-05", periods=15, freq="10D"),
        "price": [50.0 + i * 5 for i in range(15)],
        "freight_value": [10.0 + i for i in range(15)],
    })

    payments = pd.DataFrame({
        "order_id": order_ids,
        "payment_sequential": [1] * 10,
        "payment_type": (["credit_card", "boleto"] * 5),
        "payment_installments": [1, 2] * 5,
        "payment_value": [100.0 + i * 10 for i in range(10)],
    })

    reviews = pd.DataFrame({
        "review_id": [f"r{i}" for i in range(1, 9)],
        "order_id": order_ids[:8],
        "review_score": [5, 4, 3, 5, 2, 4, 5, 1],
        "review_comment_title": [None] * 8,
        "review_comment_message": [None] * 8,
        "review_creation_date": purchase_dates[:8] + pd.Timedelta(days=8),
        "review_answer_timestamp": purchase_dates[:8] + pd.Timedelta(days=9),
    })

    geolocation = pd.DataFrame({
        "geolocation_zip_code_prefix": [1001, 1002, 2001, 2002, 3001, 3002, 4001],
        "geolocation_lat": [-23.5, -23.6, -22.9, -22.8, -19.9, -19.8, -25.4],
        "geolocation_lng": [-46.6, -46.5, -43.2, -43.1, -43.9, -43.8, -49.2],
        "geolocation_city": (["sao paulo"] * 2 + ["rio de janeiro"] * 2
                             + ["belo horizonte"] * 2 + ["curitiba"]),
        "geolocation_state": ["SP", "SP", "RJ", "RJ", "MG", "MG", "PR"],
    })

    tables = {
        "customers": customers, "sellers": sellers, "products": products,
        "category_translation": category_translation, "orders": orders,
        "order_items": order_items, "payments": payments, "reviews": reviews,
        "geolocation": geolocation,
    }
    out_dir.mkdir(parents=True, exist_ok=True)
    for name, df in tables.items():
        _write(con, out_dir, name, df)


if __name__ == "__main__":
    target = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("ci_bronze")
    main(target)
    print(f"CI bronze fixture'ları hazır: {target}")
