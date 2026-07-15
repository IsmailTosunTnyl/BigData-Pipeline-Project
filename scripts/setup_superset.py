"""Superset'i dbt-duckdb star schema'sına bağlar, dataset'leri ve
iş sorusu grafiklerini REST API üzerinden otomatik oluşturur.

7 iş sorusunun tamamı + 3 KPI kartı, 6 farklı görselleştirme türüyle
(zaman serisi çizgi/alan, kategorik bar, pasta, tablo, büyük sayı) --
hepsi aynı türde bar/çizgi grafik yerine, veriye uygun grafik seçildi.

Önkoşul: `docker compose -f docker/docker-compose-superset.yml up -d`
ve `dbt run` (data/lake/warehouse.duckdb dolu olmalı).

Kullanım:
    python scripts/setup_superset.py
"""
from __future__ import annotations

import json
import sys
import time

import requests

BASE = "http://localhost:8088"
DB_URI = "duckdb:////app/data/lake/warehouse.duckdb?access_mode=read_only"


def metric(col: str, agg: str = "SUM", label: str | None = None) -> dict:
    return {
        "expressionType": "SIMPLE",
        "column": {"column_name": col},
        "aggregate": agg,
        "label": label or col,
    }


# Her giriş: (dataset şeması, tablo adı, grafik adı, params üreten fonksiyon)
#
# viz_type seçimi: gerçek zaman serisi olanlar (year_month bazlı q1/q6)
# echarts_timeseries_* ailesinde kalıyor -- ama bu aile, dataset'te bir
# "datetime" kolonu (main_dttm_col + is_dttm) VE grafiğin kendi params'ında
# granularity_sqla alanını ZORUNLU kılıyor; ikisi de eksikse
# "Datetime column not provided..." hatası veriyor. Bunu "dttm_col" alanıyla
# işaretleyip get_or_create_dataset'te otomatik ayarlıyoruz.
# Salt kategorik olanlar (state, category_en -- zaman ekseni değil) için
# doğru viz_type bu ailenin dışındaki "dist_bar" -- datetime kolonu
# gerektirmiyor ve semantik olarak da daha doğru (bunlar zaman serisi değil).
CHARTS = [
    {
        "table": "q1_monthly_revenue", "schema": "main_business",
        "name": "Aylık Gelir", "viz_type": "echarts_timeseries_line",
        "dttm_col": "year_month", "dttm_format": "%Y-%m",
        "params": lambda: {
            "viz_type": "echarts_timeseries_line", "x_axis": "year_month",
            "granularity_sqla": "year_month", "granularity": "year_month",
            "metrics": [metric("revenue")], "groupby": [], "row_limit": 100,
        },
    },
    {
        "table": "q2_revenue_by_category", "schema": "main_business",
        "name": "Kategori Bazlı Gelir (Pay Dağılımı)", "viz_type": "pie",
        "params": lambda: {
            "viz_type": "pie", "groupby": ["category_en"],
            "metric": metric("revenue"), "row_limit": 10,
            "sort_by_metric": True, "show_legend": True,
        },
    },
    {
        "table": "q3_top_sellers", "schema": "main_business",
        "name": "En İyi Satıcılar (Tablo)", "viz_type": "table",
        "params": lambda: {
            "viz_type": "table", "query_mode": "raw",
            "all_columns": ["seller_id", "city", "state", "revenue", "orders"],
            "row_limit": 15, "server_pagination": False,
        },
    },
    {
        "table": "q4_sales_by_state", "schema": "main_business",
        "name": "Eyalet Bazlı Satış", "viz_type": "dist_bar",
        "params": lambda: {
            "viz_type": "dist_bar", "groupby": ["state"],
            "metrics": [metric("revenue")], "row_limit": 100,
        },
    },
    {
        "table": "q5_delivery_time_by_state", "schema": "main_business",
        "name": "Eyalet Bazlı Ortalama Teslimat Süresi", "viz_type": "dist_bar",
        "params": lambda: {
            "viz_type": "dist_bar", "groupby": ["state"],
            "metrics": [metric("avg_delivery_days")], "row_limit": 100,
        },
    },
    {
        # Not: "echarts_timeseries_area" bu Superset kurulumunun frontend
        # eklenti kayıt defterinde YOK -- "Item with key ... is not
        # registered" hatası veriyordu. /api/v1/chart/data testi bu tür
        # hataları YAKALAYAMIYOR çünkü yalnızca backend sorgusunu çalıştırır,
        # frontend'in o viz_type için render bileşeni kayıtlı mı diye
        # bakmaz. Bu yüzden zaten tarayıcıda çalıştığı doğrulanmış
        # "echarts_timeseries_line"a (çoklu seri/renk = groupby ile) geçtik.
        "table": "q6_payment_trends", "schema": "main_business",
        "name": "Ödeme Yöntemi Trendleri (Çizgi, Ödeme Tipine Göre)", "viz_type": "echarts_timeseries_line",
        "dttm_col": "year_month", "dttm_format": "%Y-%m",
        "params": lambda: {
            "viz_type": "echarts_timeseries_line", "x_axis": "year_month",
            "granularity_sqla": "year_month", "granularity": "year_month",
            "metrics": [metric("total_value")], "groupby": ["payment_type"],
            "row_limit": 1000,
        },
    },
    {
        "table": "q7_review_score_by_category", "schema": "main_business",
        "name": "Kategori Bazlı Ortalama Review Skoru", "viz_type": "dist_bar",
        "params": lambda: {
            "viz_type": "dist_bar", "groupby": ["category_en"],
            "metrics": [metric("avg_score")], "row_limit": 100,
        },
    },
    {
        "table": "q1_monthly_revenue", "schema": "main_business",
        "name": "KPI — Toplam Gelir", "viz_type": "big_number_total",
        "params": lambda: {
            "viz_type": "big_number_total",
            "metric": metric("revenue", "SUM", "Toplam Gelir"),
            "subheader": "R$",
        },
    },
    {
        "table": "fact_orders", "schema": "main_marts",
        "name": "KPI — Toplam Sipariş", "viz_type": "big_number_total",
        "params": lambda: {
            "viz_type": "big_number_total",
            "metric": metric("order_id", "COUNT", "Toplam Sipariş"),
            "subheader": "adet",
        },
    },
    {
        "table": "fact_reviews", "schema": "main_marts",
        "name": "KPI — Ortalama Review Skoru", "viz_type": "big_number_total",
        "params": lambda: {
            "viz_type": "big_number_total",
            "metric": metric("review_score", "AVG", "Ort. Review Skoru"),
            "subheader": "/ 5",
        },
    },
]


def wait_healthy() -> None:
    for _ in range(60):
        try:
            if requests.get(f"{BASE}/health", timeout=3).text.strip() == "OK":
                return
        except requests.RequestException:
            pass
        time.sleep(3)
    sys.exit("Superset /health yanıt vermedi (zaman aşımı).")


class SupersetClient:
    def __init__(self) -> None:
        self.s = requests.Session()
        login = self.s.post(
            f"{BASE}/api/v1/security/login",
            json={"username": "admin", "password": "admin", "provider": "db", "refresh": True},
        )
        login.raise_for_status()
        self.token = login.json()["access_token"]
        self.s.headers["Authorization"] = f"Bearer {self.token}"
        self._refresh_csrf()

    def _refresh_csrf(self) -> None:
        csrf = self.s.get(f"{BASE}/api/v1/security/csrf_token/")
        csrf.raise_for_status()
        self.s.headers["X-CSRFToken"] = csrf.json()["result"]

    def post(self, path: str, **kw):
        r = self.s.post(f"{BASE}{path}", **kw)
        if not r.ok:
            print(f"HATA POST {path}: {r.status_code} {r.text[:300]}")
        return r

    def put(self, path: str, **kw):
        r = self.s.put(f"{BASE}{path}", **kw)
        if not r.ok:
            print(f"HATA PUT {path}: {r.status_code} {r.text[:300]}")
        return r

    def get(self, path: str, **kw):
        return self.s.get(f"{BASE}{path}", **kw)


def get_or_create_database(c: SupersetClient) -> int:
    existing = c.get(
        "/api/v1/database/",
        params={"q": '(filters:!((col:database_name,opr:eq,value:olist_dbt)))'},
    ).json()
    if existing.get("count"):
        return existing["result"][0]["id"]

    r = c.post(
        "/api/v1/database/",
        json={
            "database_name": "olist_dbt",
            "sqlalchemy_uri": DB_URI,
            "expose_in_sqllab": True,
        },
    )
    r.raise_for_status()
    return r.json()["id"]


def get_or_create_dataset(c: SupersetClient, db_id: int, schema: str, table: str) -> int:
    existing = c.get(
        "/api/v1/dataset/",
        params={"q": f'(filters:!((col:table_name,opr:eq,value:{table})))'},
    ).json()
    for ds in existing.get("result", []):
        if ds.get("schema") == schema:
            return ds["id"]

    r = c.post(
        "/api/v1/dataset/",
        json={"database": db_id, "schema": schema, "table_name": table},
    )
    r.raise_for_status()
    return r.json()["id"]


def ensure_dttm_column(c: SupersetClient, dataset_id: int, dttm_col: str, dttm_format: str) -> None:
    """Bir kolonu dataset'in ana datetime kolonu olarak işaretler.

    echarts_timeseries_* viz ailesi (line/area/bar), dataset'te
    main_dttm_col + ilgili kolonun is_dttm=true olmasını ZORUNLU kılıyor;
    aksi halde "Datetime column not provided..." hatası veriyor. year_month
    gibi VARCHAR bir kolonu python_date_format ile datetime olarak
    işaretlemek bunu çözüyor.
    """
    ds = c.get(f"/api/v1/dataset/{dataset_id}").json()["result"]
    if ds.get("main_dttm_col") == dttm_col:
        return  # zaten ayarlanmış, idempotent çıkış

    cols = []
    for col in ds["columns"]:
        entry = {"id": col["id"], "column_name": col["column_name"],
                  "type": col["type"], "is_dttm": col["is_dttm"]}
        if col["column_name"] == dttm_col:
            entry["is_dttm"] = True
            entry["python_date_format"] = dttm_format
        cols.append(entry)
    c._refresh_csrf()
    c.put(f"/api/v1/dataset/{dataset_id}", json={"columns": cols})
    c._refresh_csrf()
    c.put(f"/api/v1/dataset/{dataset_id}", json={"main_dttm_col": dttm_col})


def get_or_create_chart(c: SupersetClient, dataset_id: int, spec: dict) -> int:
    """Aynı isimde grafik varsa günceller (idempotent); yoksa oluşturur.

    Script'in tekrar tekrar çalıştırılması yinelenen/öksüz grafik
    biriktirmemeli -- bu yüzden create yerine slice_name'e göre arayıp
    varsa PUT ile güncelliyoruz.
    """
    params = dict(spec["params"]())
    params["datasource"] = f"{dataset_id}__table"
    body = {
        "slice_name": spec["name"],
        "viz_type": spec["viz_type"],
        "datasource_id": dataset_id,
        "datasource_type": "table",
        "params": json.dumps(params),
    }

    existing = c.get(
        "/api/v1/chart/",
        params={"q": f"(filters:!((col:slice_name,opr:eq,value:'{spec['name']}')))"},
    ).json()
    if existing.get("count"):
        chart_id = existing["result"][0]["id"]
        c._refresh_csrf()
        c.put(f"/api/v1/chart/{chart_id}", json=body)
        return chart_id

    r = c.post("/api/v1/chart/", json=body)
    r.raise_for_status()
    return r.json()["id"]


def get_or_create_dashboard(c: SupersetClient, chart_ids: list[int]) -> str:
    existing = c.get(
        "/api/v1/dashboard/",
        params={"q": "(filters:!((col:dashboard_title,opr:eq,value:'Olist İş Soruları')))"},
    ).json()
    if existing.get("count"):
        dash_id = existing["result"][0]["id"]
    else:
        r = c.post("/api/v1/dashboard/", json={"dashboard_title": "Olist İş Soruları"})
        r.raise_for_status()
        dash_id = r.json()["id"]

    for chart_id in chart_ids:
        c._refresh_csrf()
        c.put(f"/api/v1/chart/{chart_id}", json={"dashboards": [dash_id]})

    return f"{BASE}/superset/dashboard/{dash_id}/"


def main() -> None:
    print("Superset sağlık kontrolü...")
    wait_healthy()
    c = SupersetClient()
    print("Giriş başarılı. Veritabanı bağlantısı kuruluyor...")
    db_id = get_or_create_database(c)
    print(f"  database id={db_id}")

    chart_ids = []
    for spec in CHARTS:
        ds_id = get_or_create_dataset(c, db_id, spec["schema"], spec["table"])
        if spec.get("dttm_col"):
            ensure_dttm_column(c, ds_id, spec["dttm_col"], spec["dttm_format"])
        c._refresh_csrf()
        chart_id = get_or_create_chart(c, ds_id, spec)
        chart_ids.append(chart_id)
        print(f"  ✅ [{spec['viz_type']:<24}] {spec['name']} -> dataset={ds_id} chart={chart_id}")

    c._refresh_csrf()
    url = get_or_create_dashboard(c, chart_ids)
    print(f"\n✅ Tamamlandı ({len(chart_ids)} grafik). Dashboard: {url}")


if __name__ == "__main__":
    main()
