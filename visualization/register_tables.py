"""
Register the star-schema Parquet tables with the Spark Thrift Server so
Superset can query them over PyHive.

Why this is needed: processing/pipeline.py and the Thrift Server run in
separate containers, each with its own embedded Derby metastore (Derby allows
only one process at a time, so they cannot share one). The data itself lives
in HDFS — this script only registers each Parquet directory as an external
table in the Thrift Server's catalog; no data is copied.

Run from the host (uses docker exec + beeline):
  python3 visualization/register_tables.py
Print the DDL without executing:
  python3 visualization/register_tables.py --print-only

Note: the Thrift Server keeps its catalog inside its container filesystem.
If the spark stack is recreated (docker compose down/up), re-run this script.
"""

import argparse
import subprocess
import sys

TABLES = [
    "dim_customer",
    "dim_seller",
    "dim_product",
    "dim_date",
    "fact_order_items",
    "fact_payments",
    "fact_reviews",
]

# Partitioned tables need their partitions discovered after registration.
PARTITIONED = {"fact_order_items"}

# Medallion schemas for the dbt PoC: bronze=raw, silver=cleaned. Only the
# tables dbt actually reads are registered. gold is created as a database
# with an HDFS location so dbt-managed tables land in HDFS instead of the
# thriftserver's container-local warehouse dir.
MEDALLION_SOURCES = {
    "bronze": ("raw", ["customers", "orders", "order_items"]),
    "silver": ("cleaned", ["customers", "orders", "order_items"]),
}


def build_statements(base_uri):
    statements = []
    for table in TABLES:
        statements.append(
            f"CREATE TABLE IF NOT EXISTS {table} "
            f"USING PARQUET LOCATION '{base_uri}/star/{table}'"
        )
        if table in PARTITIONED:
            statements.append(f"MSCK REPAIR TABLE {table}")
    for schema, (layer, tables) in MEDALLION_SOURCES.items():
        statements.append(f"CREATE DATABASE IF NOT EXISTS {schema}")
        for table in tables:
            statements.append(
                f"CREATE TABLE IF NOT EXISTS {schema}.{table} "
                f"USING PARQUET LOCATION '{base_uri}/{layer}/{table}'"
            )
    statements.append(f"CREATE DATABASE IF NOT EXISTS gold LOCATION '{base_uri}/gold'")
    statements.append("SHOW TABLES")
    return statements


def main():
    parser = argparse.ArgumentParser(description="Register star tables in Thrift Server")
    parser.add_argument("--base-uri", default="hdfs://namenode:9000/olist")
    parser.add_argument("--container", default="spark-thriftserver")
    parser.add_argument("--jdbc-url", default="jdbc:hive2://localhost:10000")
    parser.add_argument("--print-only", action="store_true")
    args = parser.parse_args()

    sql = ";\n".join(build_statements(args.base_uri)) + ";"
    if args.print_only:
        print(sql)
        return

    result = subprocess.run(
        [
            "docker", "exec", args.container,
            "/spark/bin/beeline", "-u", args.jdbc_url, "-e", sql,
        ],
    )
    sys.exit(result.returncode)


if __name__ == "__main__":
    main()
