"""
Phase 1/2 -- Register the Parquet tables (written by processing/analysis.py
and processing/star_schema.py) so Superset can query them through the
Spark Thrift Server.

Why this script only *generates SQL* instead of registering tables itself:
Superset talks to Spark via the long-lived Spark Thrift Server process
(port 10000). Tables must be registered *inside that same process's
session* -- a separate PySpark session (like the one processing/analysis.py
uses) would register tables in its own short-lived in-memory catalog that
disappears the moment the script exits, and Superset would never see them.

The only door into the Thrift Server's live session is its JDBC/Thrift
endpoint, reachable with `beeline` (bundled in every Spark distribution,
including the spark-thriftserver container -- but not this dev container).
So the workflow is two steps, run from two different containers:

  1. Generate the SQL (this script, run in the dev container):
       docker exec -it olist-dev python visualization/register_tables.py

  2. Execute it against the live Thrift Server session (run in the
     spark-thriftserver container, which has beeline):
       docker exec -it spark-thriftserver /spark/bin/beeline \
           -u jdbc:hive2://localhost:10000 \
           -f /app/visualization/register_tables.sql
"""

from pathlib import Path

HDFS_PARQUET_DIR = "hdfs://namenode:9000/olist/parquet"
HDFS_STAR_DIR = "hdfs://namenode:9000/olist/star"

TABLES = [
    "orders",
    "order_items",
    "order_payments",
    "order_reviews",
    "customers",
    "sellers",
    "products",
    "geolocation",
    "category_translation",
]

# Star schema tables built by processing/star_schema.py (REPORT.md Section 5).
# Registered separately since they live under a different HDFS path.
STAR_TABLES = [
    "dim_date",
    "dim_customer",
    "dim_seller",
    "dim_product",
    "fact_order_items",
    "fact_order_payments",
    "fact_order_reviews",
    "fact_orders",
]

SQL_OUT = Path(__file__).parent / "register_tables.sql"


def build_sql():
    lines = []
    for table in TABLES:
        lines.append(f"DROP TABLE IF EXISTS {table};")
        lines.append(
            f"CREATE TABLE {table} USING PARQUET "
            f"LOCATION '{HDFS_PARQUET_DIR}/{table}';"
        )
    for table in STAR_TABLES:
        lines.append(f"DROP TABLE IF EXISTS {table};")
        lines.append(
            f"CREATE TABLE {table} USING PARQUET "
            f"LOCATION '{HDFS_STAR_DIR}/{table}';"
        )
    lines.append("SHOW TABLES;")
    return "\n".join(lines) + "\n"


def main():
    sql = build_sql()
    SQL_OUT.write_text(sql)
    print(f"Wrote {SQL_OUT}\n")
    print(sql)
    print("Now run it against the live Spark Thrift Server session with beeline:\n")
    print(
        "  docker exec -it spark-thriftserver /spark/bin/beeline "
        "-u jdbc:hive2://localhost:10000 "
        "-f /app/visualization/register_tables.sql"
    )


if __name__ == "__main__":
    main()
