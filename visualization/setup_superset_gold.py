"""
Superset setup for the GOLD layer (Phases 2+3) — the business analytics
dashboard, built entirely from the dbt reporting views.

Design: every chart reads a gold `rpt_*` view, so the SQL answering each
business question lives in dbt (versioned, tested, documented lineage) and
Superset stays a thin presentation layer.

Run after `dbt build`:

    python visualization/setup_superset_gold.py
"""

import sys

from setup_superset import Superset, sql_metric

WAREHOUSE_DB_NAME = "Olist Warehouse (Postgres)"
WAREHOUSE_URI = "postgresql+psycopg2://olist:olist@warehouse-db:5432/olist"

DASHBOARD_TITLE = "Olist Business Analytics (Gold)"

# gold datasets: the 8 reporting views + the star schema itself (facts/dims
# registered too so ad-hoc exploration in SQL Lab starts from gold, not raw)
RPT_TABLES = [
    "rpt_kpis",
    "rpt_monthly_revenue",
    "rpt_revenue_by_category",
    "rpt_top_sellers",
    "rpt_sales_by_state",
    "rpt_delivery_by_state",
    "rpt_payment_trends",
    "rpt_review_by_category",
]
STAR_TABLES = [
    "fact_orders", "fact_order_items", "fact_payments",
    "dim_customers", "dim_products", "dim_sellers", "dim_date",
]

KPI = dict(width=2.4, height=18)

CHARTS = [
    # ---- KPI row ---------------------------------------------------------
    {
        "slice_name": "Total Revenue (R$)",
        "dataset": "rpt_kpis",
        "viz_type": "big_number_total",
        "params": {"viz_type": "big_number_total",
                   "metric": sql_metric("max(total_revenue)", "Total Revenue"),
                   "y_axis_format": "SMART_NUMBER"},
        "width": 3, "height": 18,
    },
    {
        "slice_name": "Total Orders",
        "dataset": "rpt_kpis",
        "viz_type": "big_number_total",
        "params": {"viz_type": "big_number_total",
                   "metric": sql_metric("max(total_orders)", "Total Orders"),
                   "y_axis_format": "SMART_NUMBER"},
        "width": 3, "height": 18,
    },
    {
        "slice_name": "Unique Customers",
        "dataset": "rpt_kpis",
        "viz_type": "big_number_total",
        "params": {"viz_type": "big_number_total",
                   "metric": sql_metric("max(total_customers)", "Customers"),
                   "y_axis_format": "SMART_NUMBER"},
        "width": 2, "height": 18,
    },
    {
        "slice_name": "Avg Review Score",
        "dataset": "rpt_kpis",
        "viz_type": "big_number_total",
        "params": {"viz_type": "big_number_total",
                   "metric": sql_metric("max(avg_review_score)", "Avg Review")},
        "width": 2, "height": 18,
    },
    {
        "slice_name": "Avg Delivery Days",
        "dataset": "rpt_kpis",
        "viz_type": "big_number_total",
        "params": {"viz_type": "big_number_total",
                   "metric": sql_metric("max(avg_delivery_days)", "Avg Delivery")},
        "width": 2, "height": 18,
    },
    # ---- business question charts ---------------------------------------
    {
        "slice_name": "Monthly Revenue (R$)",
        "dataset": "rpt_monthly_revenue",
        "viz_type": "echarts_timeseries_line",
        "params": {"viz_type": "echarts_timeseries_line",
                   "x_axis": "month_start",
                   "time_grain_sqla": "P1M",
                   "metrics": [sql_metric("sum(revenue)", "Revenue")],
                   "groupby": [], "row_limit": 1000,
                   "y_axis_format": "SMART_NUMBER", "show_legend": False},
        "width": 12, "height": 50,
    },
    {
        "slice_name": "Revenue by Product Category (Top 10)",
        "dataset": "rpt_revenue_by_category",
        "viz_type": "echarts_timeseries_bar",
        "params": {"viz_type": "echarts_timeseries_bar",
                   "x_axis": "category_name",
                   "x_axis_sort": "Revenue", "x_axis_sort_asc": False,
                   "metrics": [sql_metric("sum(revenue)", "Revenue")],
                   "groupby": [], "row_limit": 10,
                   "y_axis_format": "SMART_NUMBER"},
        "width": 6, "height": 50,
    },
    {
        "slice_name": "Sales by Customer State (R$)",
        "dataset": "rpt_sales_by_state",
        "viz_type": "echarts_timeseries_bar",
        "params": {"viz_type": "echarts_timeseries_bar",
                   "x_axis": "state",
                   "x_axis_sort": "Revenue", "x_axis_sort_asc": False,
                   "metrics": [sql_metric("sum(revenue)", "Revenue")],
                   "groupby": [], "row_limit": 30,
                   "y_axis_format": "SMART_NUMBER"},
        "width": 6, "height": 50,
    },
    {
        "slice_name": "Average Delivery Days by State",
        "dataset": "rpt_delivery_by_state",
        "viz_type": "echarts_timeseries_bar",
        "params": {"viz_type": "echarts_timeseries_bar",
                   "x_axis": "state",
                   "x_axis_sort": "Avg Delivery Days", "x_axis_sort_asc": False,
                   "metrics": [sql_metric("avg(avg_delivery_days)",
                                          "Avg Delivery Days")],
                   "groupby": [], "row_limit": 30},
        "width": 6, "height": 50,
    },
    {
        "slice_name": "Payment Method Trends (Monthly R$)",
        "dataset": "rpt_payment_trends",
        "viz_type": "echarts_timeseries_line",
        "params": {"viz_type": "echarts_timeseries_line",
                   "x_axis": "month_start",
                   "time_grain_sqla": "P1M",
                   "metrics": [sql_metric("sum(payment_value)", "Value")],
                   "groupby": ["payment_type"], "row_limit": 5000,
                   "y_axis_format": "SMART_NUMBER"},
        "width": 6, "height": 50,
    },
    {
        "slice_name": "Top 10 Sellers by Revenue",
        "dataset": "rpt_top_sellers",
        "viz_type": "table",
        "params": {"viz_type": "table",
                   "query_mode": "raw",
                   "all_columns": ["seller_id", "city", "state", "revenue",
                                   "orders", "avg_review_score"],
                   "order_by_cols": ["[\"revenue\", false]"],
                   "row_limit": 10},
        "width": 6, "height": 50,
    },
    {
        "slice_name": "Avg Review Score by Category (Top/Bottom)",
        "dataset": "rpt_review_by_category",
        "viz_type": "echarts_timeseries_bar",
        "params": {"viz_type": "echarts_timeseries_bar",
                   "x_axis": "category_name",
                   "x_axis_sort": "Avg Review", "x_axis_sort_asc": False,
                   "metrics": [sql_metric("avg(avg_review_score)", "Avg Review")],
                   "groupby": [], "row_limit": 15},
        "width": 6, "height": 50,
    },
]


def main():
    ss = Superset()
    print(f"Logging in ...")
    ss.login()

    db_id = ss.find_one("database", "database_name", WAREHOUSE_DB_NAME)
    if not db_id:
        import requests as _r
        r = ss.s.post(f"{ss.base}/api/v1/database/",
                      json={"database_name": WAREHOUSE_DB_NAME,
                            "sqlalchemy_uri": WAREHOUSE_URI,
                            "expose_in_sqllab": True})
        r.raise_for_status()
        db_id = r.json()["id"]
        print(f"[+] database '{WAREHOUSE_DB_NAME}' created (id={db_id})")
    else:
        print(f"[=] database '{WAREHOUSE_DB_NAME}' exists (id={db_id})")

    dataset_ids = {}
    for table in RPT_TABLES + STAR_TABLES:
        dataset_ids[table] = ss.ensure_dataset(db_id, table, schema="gold")

    chart_ids = [ss.ensure_chart(spec, dataset_ids) for spec in CHARTS]
    dash_id = ss.ensure_dashboard(DASHBOARD_TITLE, CHARTS, chart_ids)

    print(f"\nDone. Dashboard: {ss.base}/superset/dashboard/{dash_id}/")


if __name__ == "__main__":
    sys.exit(main())
