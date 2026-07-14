"""Superset'i dbt-duckdb star schema'sına bağlar, dataset'leri ve
iş sorusu grafiklerini REST API üzerinden otomatik oluşturur.

Önkoşul: `docker compose -f docker/docker-compose-superset.yml up -d`
ve `dbt run` (data/lake/warehouse.duckdb dolu olmalı).

Kullanım:
    python scripts/setup_superset.py
"""
from __future__ import annotations

import sys
import time

import requests

BASE = "http://localhost:8088"
DB_URI = "duckdb:////app/data/lake/warehouse.duckdb?access_mode=read_only"

CHARTS = [
    {
        "table": "q1_monthly_revenue",
        "schema": "main_business",
        "name": "Aylık Gelir",
        "viz_type": "echarts_timeseries_line",
        "x": "year_month",
        "metric": "revenue",
    },
    {
        "table": "q2_revenue_by_category",
        "schema": "main_business",
        "name": "Kategori Bazlı Gelir",
        "viz_type": "echarts_timeseries_bar",
        "x": "category_en",
        "metric": "revenue",
    },
    {
        "table": "q4_sales_by_state",
        "schema": "main_business",
        "name": "Eyalet Bazlı Satış",
        "viz_type": "echarts_timeseries_bar",
        "x": "state",
        "metric": "revenue",
    },
    {
        "table": "q5_delivery_time_by_state",
        "schema": "main_business",
        "name": "Eyalet Bazlı Ortalama Teslimat Süresi",
        "viz_type": "echarts_timeseries_bar",
        "x": "state",
        "metric": "avg_delivery_days",
    },
    {
        "table": "q7_review_score_by_category",
        "schema": "main_business",
        "name": "Kategori Bazlı Ortalama Review Skoru",
        "viz_type": "echarts_timeseries_bar",
        "x": "category_en",
        "metric": "avg_score",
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
            print(f"HATA {path}: {r.status_code} {r.text[:300]}")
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
        params={
            "q": f'(filters:!((col:table_name,opr:eq,value:{table})))'
        },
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


def create_chart(c: SupersetClient, dataset_id: int, spec: dict) -> int:
    params = {
        "datasource": f"{dataset_id}__table",
        "viz_type": spec["viz_type"],
        "x_axis": spec["x"],
        "metrics": [{
            "expressionType": "SIMPLE",
            "column": {"column_name": spec["metric"]},
            "aggregate": "SUM",
            "label": spec["metric"],
        }],
        "groupby": [],
        "row_limit": 100,
    }
    r = c.post(
        "/api/v1/chart/",
        json={
            "slice_name": spec["name"],
            "viz_type": spec["viz_type"],
            "datasource_id": dataset_id,
            "datasource_type": "table",
            "params": str(params).replace("'", '"'),
        },
    )
    r.raise_for_status()
    return r.json()["id"]


def get_or_create_dashboard(c: SupersetClient, chart_ids: list[int]) -> str:
    existing = c.get(
        "/api/v1/dashboard/",
        params={"q": '(filters:!((col:dashboard_title,opr:eq,value:"Olist İş Soruları")))'},
    ).json()
    if existing.get("count"):
        dash_id = existing["result"][0]["id"]
    else:
        r = c.post("/api/v1/dashboard/", json={"dashboard_title": "Olist İş Soruları"})
        r.raise_for_status()
        dash_id = r.json()["id"]

    # Her grafiği dashboard'a bağla: chart'ın kendi `dashboards` alanını güncelle.
    for chart_id in chart_ids:
        c._refresh_csrf()
        c.s.put(f"{BASE}/api/v1/chart/{chart_id}", json={"dashboards": [dash_id]})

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
        c._refresh_csrf()
        chart_id = create_chart(c, ds_id, spec)
        chart_ids.append(chart_id)
        print(f"  ✅ {spec['name']} -> dataset={ds_id} chart={chart_id}")

    c._refresh_csrf()
    url = get_or_create_dashboard(c, chart_ids)
    print(f"\n✅ Tamamlandı. Dashboard: {url}")


if __name__ == "__main__":
    main()
