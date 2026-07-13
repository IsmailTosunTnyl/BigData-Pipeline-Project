"""
Phase 1 — Configure Superset via its REST API (idempotent):

  1. Database connection to the Spark ThriftServer (hive://).
  2. Datasets for the 9 physical tables + 2 virtual (joined) datasets.
  3. Five charts and an "Olist E-Commerce Overview" dashboard.

Run from the host after `register_tables.py`:

    python visualization/setup_superset.py

Env overrides: SUPERSET_URL (default http://localhost:18088),
               SUPERSET_USER / SUPERSET_PASSWORD (default admin/admin).
"""

import json
import os
import sys

import requests

SUPERSET_URL = os.environ.get("SUPERSET_URL", "http://localhost:18088")
USERNAME = os.environ.get("SUPERSET_USER", "admin")
PASSWORD = os.environ.get("SUPERSET_PASSWORD", "admin")

# Superset reaches the ThriftServer over the internal Docker network
SQLALCHEMY_URI = "hive://hive@spark-thriftserver:10000/default"
DATABASE_NAME = "Spark ThriftServer (Olist)"

PHYSICAL_TABLES = [
    "customers",
    "geolocation",
    "order_items",
    "order_payments",
    "order_reviews",
    "orders",
    "products",
    "sellers",
    "product_category_translation",
]

VIRTUAL_DATASETS = {
    # order items enriched with customer state + purchase timestamp
    "order_items_enriched": """
SELECT
    o.order_id,
    o.order_purchase_timestamp,
    o.order_status,
    c.customer_state,
    c.customer_city,
    oi.price,
    oi.freight_value
FROM orders o
JOIN customers  c  ON o.customer_id = c.customer_id
JOIN order_items oi ON o.order_id   = oi.order_id
""",
    # order items with English category names
    "category_sales": """
SELECT
    oi.order_id,
    oi.price,
    COALESCE(t.product_category_name_english,
             p.product_category_name,
             'unknown') AS category
FROM order_items oi
JOIN products p
    ON oi.product_id = p.product_id
LEFT JOIN product_category_translation t
    ON p.product_category_name = t.product_category_name
""",
}


def sql_metric(expression, label):
    return {"expressionType": "SQL", "sqlExpression": expression, "label": label}


CHARTS = [
    {
        "slice_name": "Monthly Orders",
        "dataset": "orders",
        "viz_type": "echarts_timeseries_line",
        "params": {
            "viz_type": "echarts_timeseries_line",
            "x_axis": "order_purchase_timestamp",
            "time_grain_sqla": "P1M",
            "metrics": [sql_metric("COUNT(*)", "Orders")],
            "groupby": [],
            "row_limit": 10000,
            "rich_tooltip": True,
            "show_legend": False,
            "y_axis_format": "SMART_NUMBER",
        },
        "width": 12,
        "height": 50,
    },
    {
        "slice_name": "Revenue by Customer State",
        "dataset": "order_items_enriched",
        "viz_type": "echarts_timeseries_bar",
        "params": {
            "viz_type": "echarts_timeseries_bar",
            "x_axis": "customer_state",
            "x_axis_sort": "Revenue",
            "x_axis_sort_asc": False,
            "metrics": [sql_metric("SUM(price)", "Revenue")],
            "groupby": [],
            "row_limit": 30,
            "y_axis_format": "SMART_NUMBER",
        },
        "width": 6,
        "height": 50,
    },
    {
        "slice_name": "Top 10 Product Categories by Revenue",
        "dataset": "category_sales",
        "viz_type": "echarts_timeseries_bar",
        "params": {
            "viz_type": "echarts_timeseries_bar",
            "x_axis": "category",
            "x_axis_sort": "Revenue",
            "x_axis_sort_asc": False,
            "metrics": [sql_metric("SUM(price)", "Revenue")],
            "groupby": [],
            "row_limit": 10,
            "y_axis_format": "SMART_NUMBER",
        },
        "width": 6,
        "height": 50,
    },
    {
        "slice_name": "Payment Method Share",
        "dataset": "order_payments",
        "viz_type": "pie",
        "params": {
            "viz_type": "pie",
            "groupby": ["payment_type"],
            "metric": sql_metric("SUM(payment_value)", "Total Paid"),
            "row_limit": 10,
            "donut": True,
            "label_type": "key_percent",
            "show_labels_threshold": 2,
        },
        "width": 6,
        "height": 50,
    },
    {
        "slice_name": "Review Score Distribution",
        "dataset": "order_reviews",
        "viz_type": "echarts_timeseries_bar",
        "params": {
            "viz_type": "echarts_timeseries_bar",
            "x_axis": "review_score",
            "metrics": [sql_metric("COUNT(*)", "Reviews")],
            "groupby": [],
            "row_limit": 10,
            "y_axis_format": "SMART_NUMBER",
        },
        "width": 6,
        "height": 50,
    },
]

DASHBOARD_TITLE = "Olist E-Commerce Overview"


class Superset:
    def __init__(self):
        self.s = requests.Session()
        self.base = SUPERSET_URL

    def login(self):
        r = self.s.post(
            f"{self.base}/api/v1/security/login",
            json={"username": USERNAME, "password": PASSWORD,
                  "provider": "db", "refresh": True},
        )
        r.raise_for_status()
        self.s.headers["Authorization"] = f"Bearer {r.json()['access_token']}"
        r = self.s.get(f"{self.base}/api/v1/security/csrf_token/")
        r.raise_for_status()
        self.s.headers["X-CSRFToken"] = r.json()["result"]
        self.s.headers["Referer"] = self.base

    def find_one(self, endpoint, filter_col, value, extra_filters=()):
        q = {"filters": [{"col": filter_col, "opr": "eq", "value": value},
                         *extra_filters]}
        r = self.s.get(f"{self.base}/api/v1/{endpoint}/",
                       params={"q": json.dumps(q)})
        r.raise_for_status()
        results = r.json()["result"]
        return results[0]["id"] if results else None

    def ensure_database(self):
        db_id = self.find_one("database", "database_name", DATABASE_NAME)
        if db_id:
            print(f"[=] database '{DATABASE_NAME}' exists (id={db_id})")
            return db_id
        r = self.s.post(
            f"{self.base}/api/v1/database/",
            json={"database_name": DATABASE_NAME,
                  "sqlalchemy_uri": SQLALCHEMY_URI,
                  "expose_in_sqllab": True},
        )
        r.raise_for_status()
        db_id = r.json()["id"]
        print(f"[+] database '{DATABASE_NAME}' created (id={db_id})")
        return db_id

    def ensure_dataset(self, db_id, table_name, sql=None, schema="default"):
        # scope the lookup to our database + schema so a same-named dataset
        # on another connection is never picked up by mistake
        ds_id = self.find_one(
            "dataset", "table_name", table_name,
            extra_filters=[{"col": "database", "opr": "rel_o_m", "value": db_id},
                           {"col": "schema", "opr": "eq", "value": schema}])
        if ds_id:
            if sql:
                # keep virtual dataset definitions in sync on re-runs
                r = self.s.put(f"{self.base}/api/v1/dataset/{ds_id}",
                               json={"sql": sql.strip()})
                r.raise_for_status()
                print(f"[=] dataset '{table_name}' exists (id={ds_id}), SQL synced")
            else:
                print(f"[=] dataset '{table_name}' exists (id={ds_id})")
            return ds_id
        payload = {"database": db_id, "schema": schema,
                   "table_name": table_name}
        if sql:
            payload["sql"] = sql.strip()
        r = self.s.post(f"{self.base}/api/v1/dataset/", json=payload)
        r.raise_for_status()
        ds_id = r.json()["id"]
        print(f"[+] dataset '{table_name}' created (id={ds_id})")
        return ds_id

    def ensure_chart(self, spec, dataset_ids):
        chart_id = self.find_one("chart", "slice_name", spec["slice_name"])
        ds_id = dataset_ids[spec["dataset"]]
        params = dict(spec["params"])
        params["datasource"] = f"{ds_id}__table"
        body = {
            "slice_name": spec["slice_name"],
            "viz_type": spec["viz_type"],
            "datasource_id": ds_id,
            "datasource_type": "table",
            "params": json.dumps(params),
        }
        if chart_id:
            r = self.s.put(f"{self.base}/api/v1/chart/{chart_id}", json=body)
            r.raise_for_status()
            print(f"[=] chart '{spec['slice_name']}' updated (id={chart_id})")
        else:
            r = self.s.post(f"{self.base}/api/v1/chart/", json=body)
            r.raise_for_status()
            chart_id = r.json()["id"]
            print(f"[+] chart '{spec['slice_name']}' created (id={chart_id})")
        return chart_id

    def ensure_dashboard(self, title, charts, chart_ids):
        dash_id = self.find_one("dashboard", "dashboard_title", title)
        position = self.build_position(title, charts, chart_ids)
        body = {
            "dashboard_title": title,
            "published": True,
            "position_json": json.dumps(position),
        }
        if dash_id:
            r = self.s.put(f"{self.base}/api/v1/dashboard/{dash_id}", json=body)
            r.raise_for_status()
            print(f"[=] dashboard updated (id={dash_id})")
        else:
            r = self.s.post(f"{self.base}/api/v1/dashboard/", json=body)
            r.raise_for_status()
            dash_id = r.json()["id"]
            print(f"[+] dashboard created (id={dash_id})")
        # attach every chart to the dashboard
        for spec, chart_id in zip(charts, chart_ids):
            r = self.s.put(f"{self.base}/api/v1/chart/{chart_id}",
                           json={"dashboards": [dash_id]})
            r.raise_for_status()
        return dash_id

    @staticmethod
    def build_position(title, charts, chart_ids):
        """Simple grid layout driven by each chart's width/height spec."""
        pos = {
            "DASHBOARD_VERSION_KEY": "v2",
            "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
            "GRID_ID": {"type": "GRID", "id": "GRID_ID",
                        "children": [], "parents": ["ROOT_ID"]},
            "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER",
                          "meta": {"text": title}},
        }
        row_no, col_used = 0, 12  # force a new row for the first chart
        for spec, chart_id in zip(charts, chart_ids):
            width = spec["width"]
            if col_used + width > 12:
                row_no += 1
                row_id = f"ROW-{row_no}"
                pos["GRID_ID"]["children"].append(row_id)
                pos[row_id] = {"type": "ROW", "id": row_id, "children": [],
                               "parents": ["ROOT_ID", "GRID_ID"],
                               "meta": {"background": "BACKGROUND_TRANSPARENT"}}
                col_used = 0
            row_id = f"ROW-{row_no}"
            chart_key = f"CHART-{chart_id}"
            pos[row_id]["children"].append(chart_key)
            pos[chart_key] = {
                "type": "CHART", "id": chart_key, "children": [],
                "parents": ["ROOT_ID", "GRID_ID", row_id],
                "meta": {"chartId": chart_id, "sliceName": spec["slice_name"],
                         "width": width, "height": spec["height"]},
            }
            col_used += width
        return pos


def main():
    ss = Superset()
    print(f"Logging in to {SUPERSET_URL} ...")
    ss.login()

    db_id = ss.ensure_database()

    dataset_ids = {}
    for table in PHYSICAL_TABLES:
        dataset_ids[table] = ss.ensure_dataset(db_id, table)
    for name, sql in VIRTUAL_DATASETS.items():
        dataset_ids[name] = ss.ensure_dataset(db_id, name, sql=sql)

    chart_ids = [ss.ensure_chart(spec, dataset_ids) for spec in CHARTS]
    dash_id = ss.ensure_dashboard(DASHBOARD_TITLE, CHARTS, chart_ids)

    print(f"\nDone. Dashboard: {SUPERSET_URL}/superset/dashboard/{dash_id}/")


if __name__ == "__main__":
    sys.exit(main())
