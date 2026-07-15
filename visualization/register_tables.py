"""
Phase 1 — Ingest & Visualize (part 2 of 2)

`processing/analysis.py` already wrote the 9 raw tables to MinIO as Parquet
(s3a://olist-data/<table>/). This script:

  1. Materializes those Parquet files into a local DuckDB file
     (data/phase1.duckdb) via DuckDB's httpfs/s3 extensions, so Superset has
     a plain SQL database to query (Superset needs a SQLAlchemy-speakable
     engine; DuckDB reading straight from MinIO on every chart query works
     too, but a local file keeps every chart query fast and avoids
     reconfiguring S3 credentials on each ad-hoc connection).
  2. Registers that DuckDB file as a Superset database connection.
  3. Registers 4 physical-table datasets + 2 virtual (SQL join) datasets.
  4. Creates 3 simple charts and one dashboard bundling them, per the
     Phase 1 requirement: "create a few simple charts/diagrams,
     no advanced transformations required."

Prerequisites: MinIO running on localhost:9000 with the `olist-data` bucket
populated (run processing/analysis.py first), and Superset running on
localhost:8088 with an admin/admin user (see reports/REPORT.md for exact
setup commands used).
"""
import json
from pathlib import Path

import duckdb
import requests

ROOT = Path(__file__).resolve().parent.parent
DUCKDB_PATH = ROOT / "data" / "phase1.duckdb"

MINIO_ENDPOINT = "localhost:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"
BUCKET = "olist-data"

SUPERSET_BASE = "http://localhost:8088"
SUPERSET_USER = "admin"
SUPERSET_PASSWORD = "admin"

RAW_TABLES = [
    "orders", "order_items", "payments", "reviews",
    "customers", "sellers", "products", "category_translation", "geolocation",
]

PHYSICAL_DATASETS = ["orders", "order_items", "customers", "products"]

VIRTUAL_DATASETS = {
    "orders_by_customer_state": """
        select o.order_id, o.order_purchase_timestamp, c.customer_state
        from orders o join customers c on o.customer_id = c.customer_id
    """,
    "revenue_by_product_category": """
        select oi.order_id, oi.price, p.product_category_name
        from order_items oi join products p on oi.product_id = p.product_id
    """,
}


def materialize_duckdb() -> None:
    con = duckdb.connect(str(DUCKDB_PATH))
    con.execute("install httpfs; load httpfs;")
    con.execute(f"""
        set s3_endpoint='{MINIO_ENDPOINT}';
        set s3_access_key_id='{MINIO_ACCESS_KEY}';
        set s3_secret_access_key='{MINIO_SECRET_KEY}';
        set s3_use_ssl=false;
        set s3_url_style='path';
    """)
    for table in RAW_TABLES:
        con.execute(
            f"create or replace table {table} as "
            f"select * from read_parquet('s3://{BUCKET}/{table}/*.parquet')"
        )
        n = con.execute(f"select count(*) from {table}").fetchone()[0]
        print(f"  duckdb.{table:<22} {n} rows")
    con.close()


class SupersetClient:
    def __init__(self):
        self.base = SUPERSET_BASE
        self.session = requests.Session()
        r = self.session.post(f"{self.base}/api/v1/security/login", json={
            "username": SUPERSET_USER, "password": SUPERSET_PASSWORD,
            "provider": "db", "refresh": True,
        })
        r.raise_for_status()
        self.session.headers["Authorization"] = f"Bearer {r.json()['access_token']}"
        csrf = self.session.get(f"{self.base}/api/v1/security/csrf_token/").json()["result"]
        self.session.headers["X-CSRFToken"] = csrf

    def _find(self, endpoint: str, col: str, value: str) -> int | None:
        q = f"(filters:!((col:{col},opr:eq,value:'{value}')))"
        r = self.session.get(f"{self.base}/api/v1/{endpoint}/", params={"q": q})
        r.raise_for_status()
        result = r.json()
        return result["result"][0]["id"] if result["count"] else None

    def get_or_create_database(self, name: str, sqlalchemy_uri: str) -> int:
        existing_id = self._find("database", "database_name", name)
        if existing_id is not None:
            return existing_id
        r = self.session.post(f"{self.base}/api/v1/database/", json={
            "database_name": name, "sqlalchemy_uri": sqlalchemy_uri, "expose_in_sqllab": True,
            # DuckDB is single-writer; the file was already populated by materialize_duckdb()
            # above, so open every Superset connection read-only to avoid lock conflicts when
            # the dashboard fires several chart queries concurrently.
            "extra": json.dumps({"engine_params": {"connect_args": {"read_only": True}}}),
        })
        r.raise_for_status()
        return r.json()["id"]

    def get_or_create_dataset(self, database_id: int, table_name: str, sql: str | None = None) -> int:
        existing_id = self._find("dataset", "table_name", table_name)
        if existing_id is not None:
            return existing_id
        payload = {"database": database_id, "table_name": table_name, "schema": "main"}
        if sql:
            payload["sql"] = sql.strip()
        r = self.session.post(f"{self.base}/api/v1/dataset/", json=payload)
        r.raise_for_status()
        return r.json()["id"]

    def get_or_create_chart(self, slice_name: str, datasource_id: int, params: dict) -> int:
        existing_id = self._find("chart", "slice_name", slice_name)
        if existing_id is not None:
            self.session.put(f"{self.base}/api/v1/chart/{existing_id}", json={"params": json.dumps(params)})
            return existing_id
        r = self.session.post(f"{self.base}/api/v1/chart/", json={
            "slice_name": slice_name,
            "viz_type": params["viz_type"],
            "datasource_id": datasource_id,
            "datasource_type": "table",
            "params": json.dumps(params),
        })
        r.raise_for_status()
        return r.json()["id"]

    def get_or_create_dashboard(self, title: str, chart_ids: list[int]) -> int:
        dash_id = self._find("dashboard", "dashboard_title", title)
        if dash_id is None:
            r = self.session.post(f"{self.base}/api/v1/dashboard/", json={"dashboard_title": title})
            r.raise_for_status()
            dash_id = r.json()["id"]
        for chart_id in chart_ids:
            self.session.put(f"{self.base}/api/v1/chart/{chart_id}", json={"dashboards": [dash_id]})
        return dash_id


def main() -> None:
    print("Materializing MinIO Parquet -> local DuckDB file for Superset...")
    materialize_duckdb()

    client = SupersetClient()

    db_id = client.get_or_create_database(
        "olist_phase1_duckdb", f"duckdb:///{DUCKDB_PATH.resolve()}"
    )
    print(f"Superset database id={db_id}")

    dataset_ids = {}
    for table in PHYSICAL_DATASETS:
        dataset_ids[table] = client.get_or_create_dataset(db_id, table)
    for name, sql in VIRTUAL_DATASETS.items():
        dataset_ids[name] = client.get_or_create_dataset(db_id, name, sql)
    print(f"Datasets: {dataset_ids}")

    chart_ids = [
        client.get_or_create_chart(
            "Orders per Month", dataset_ids["orders"],
            {
                "datasource": f"{dataset_ids['orders']}__table",
                "viz_type": "echarts_timeseries_bar",
                "x_axis": "order_purchase_timestamp",
                "time_grain_sqla": "P1M",
                "metrics": [{"expressionType": "SQL", "sqlExpression": "count(*)", "label": "num_orders"}],
                "groupby": [],
                "row_limit": 100,
                "x_axis_sort_asc": True,
            },
        ),
        client.get_or_create_chart(
            "Orders by Customer State", dataset_ids["orders_by_customer_state"],
            {
                "datasource": f"{dataset_ids['orders_by_customer_state']}__table",
                "viz_type": "echarts_timeseries_bar",
                "x_axis": "customer_state",
                "metrics": [{"expressionType": "SQL", "sqlExpression": "count(*)", "label": "num_orders"}],
                "groupby": [],
                "row_limit": 30,
            },
        ),
        client.get_or_create_chart(
            "Revenue by Product Category", dataset_ids["revenue_by_product_category"],
            {
                "datasource": f"{dataset_ids['revenue_by_product_category']}__table",
                "viz_type": "echarts_timeseries_bar",
                "x_axis": "product_category_name",
                "metrics": [{"expressionType": "SQL", "sqlExpression": "sum(price)", "label": "revenue"}],
                "groupby": [],
                "row_limit": 15,
            },
        ),
    ]
    print(f"Chart ids: {chart_ids}")

    dash_id = client.get_or_create_dashboard("Olist Phase 1 - Ingest & Visualize", chart_ids)
    print(f"Dashboard id={dash_id} -> {SUPERSET_BASE}/superset/dashboard/{dash_id}/")


if __name__ == "__main__":
    main()
