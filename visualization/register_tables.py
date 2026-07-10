"""
Phase 1 — Register the Parquet tables in the Spark ThriftServer metastore
so Superset (connected via hive://) can see and query them.

The ThriftServer keeps its (Derby) metastore inside the container, so this
script is idempotent and must simply be re-run if the container is recreated.

Run from the host (needs `pyhive[hive_pure_sasl]`):

    python visualization/register_tables.py

The default port matches the host mapping in docker/docker-compose-spark.yml
(11000 -> container 10000); point it elsewhere with THRIFT_HOST / THRIFT_PORT.
"""

import os

from pyhive import hive

THRIFT_HOST = os.environ.get("THRIFT_HOST", "localhost")
THRIFT_PORT = int(os.environ.get("THRIFT_PORT", "11000"))
HDFS_BASE = os.environ.get("HDFS_BASE", "hdfs://namenode:9000/olist")

TABLES = [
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


def main():
    print(f"Connecting to ThriftServer at {THRIFT_HOST}:{THRIFT_PORT} ...")
    conn = hive.Connection(host=THRIFT_HOST, port=THRIFT_PORT, username="hive")
    cursor = conn.cursor()

    for table in TABLES:
        location = f"{HDFS_BASE}/{table}"
        print(f"Registering table '{table}' -> {location}")
        # Re-create so a re-run picks up fresh Parquet locations/schemas
        cursor.execute(f"DROP TABLE IF EXISTS {table}")
        cursor.execute(
            f"CREATE TABLE {table} USING PARQUET LOCATION '{location}'"
        )

    print("\n=== Registered tables ===")
    cursor.execute("SHOW TABLES")
    for row in cursor.fetchall():
        print(f"  {row}")

    print("\n=== Row counts ===")
    for table in TABLES:
        cursor.execute(f"SELECT COUNT(*) FROM {table}")
        count = cursor.fetchone()[0]
        print(f"  {table:<32} {count:>10}")

    cursor.close()
    conn.close()
    print("\nDone.")


if __name__ == "__main__":
    main()
