"""pipeline/transform.py'deki GOLD_SQL (star schema) dönüşümlerinin
doğruluğunu küçük sentetik silver tablolarıyla doğrular.
"""
import pandas as pd

from pipeline.transform import GOLD_SQL


def test_dim_date_covers_full_2016_2018_range(con):
    out = con.execute(GOLD_SQL["dim_date"]).fetchdf()

    expected_days = (pd.Timestamp("2018-12-31") - pd.Timestamp("2016-01-01")).days + 1
    assert len(out) == expected_days

    row = out[out["full_date"] == pd.Timestamp("2016-01-01")].iloc[0]
    assert row["date_key"] == 20160101
    assert row["year"] == 2016
    assert row["month"] == 1


def test_fact_order_items_computes_gross_revenue(con):
    orders = pd.DataFrame({
        "order_id": ["o1"],
        "customer_id": ["c1"],
        "order_status": ["delivered"],
        "order_purchase_timestamp": pd.to_datetime(["2018-03-15 10:00:00"]),
        "order_delivered_customer_date": pd.to_datetime(["2018-03-20 10:00:00"]),
        "order_estimated_delivery_date": pd.to_datetime(["2018-03-25 10:00:00"]),
    })
    items = pd.DataFrame({
        "order_id": ["o1"],
        "order_item_id": [1],
        "product_id": ["p1"],
        "seller_id": ["s1"],
        "price": [100.0],
        "freight_value": [15.0],
    })
    con.register("silver_orders", orders)
    con.register("silver_order_items", items)

    out = con.execute(GOLD_SQL["fact_order_items"]).fetchdf()

    assert len(out) == 1
    assert out.loc[0, "gross_revenue"] == 115.0
    assert out.loc[0, "purchase_date_key"] == 20180315


def test_fact_orders_delivery_and_estimated_days(con):
    orders = pd.DataFrame({
        "order_id": ["o1"],
        "customer_id": ["c1"],
        "order_status": ["delivered"],
        "order_purchase_timestamp": pd.to_datetime(["2018-01-01 00:00:00"]),
        "order_delivered_customer_date": pd.to_datetime(["2018-01-08 00:00:00"]),
        "order_estimated_delivery_date": pd.to_datetime(["2018-01-15 00:00:00"]),
    })
    con.register("silver_orders", orders)

    out = con.execute(GOLD_SQL["fact_orders"]).fetchdf()

    assert out.loc[0, "delivery_days"] == 7
    assert out.loc[0, "estimated_days"] == 14
