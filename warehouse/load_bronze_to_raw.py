"""
Load — the "L" of ELT: copy bronze Parquet from the lake (MinIO) into the
warehouse's `raw` schema, 1:1, no transformations.

Why a plain loader and not more Spark: at this point the heavy lifting
(parsing 9 CSVs, typing, landing an immutable copy) is done. Moving ~54 MB
of Parquet into Postgres is an I/O task, not a distributed-compute task —
pyarrow + COPY does it in seconds and keeps the dependency surface small.
All *transformations* happen afterwards, in dbt, inside the warehouse
(that's what makes the approach ELT rather than ETL).

Runs inside Airflow (PythonOperator) or standalone:

    python warehouse/load_bronze_to_raw.py

Config via env vars (defaults are the in-docker endpoints; for host runs set
MINIO_ENDPOINT=localhost:19001 and WAREHOUSE_HOST=localhost WAREHOUSE_PORT=15432):
"""

import io
import os
import time

import psycopg2
import pyarrow.csv as pacsv
import pyarrow.dataset as ds
import pyarrow.fs as pafs

MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "minio:9000")
MINIO_ACCESS_KEY = os.environ.get("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.environ.get("MINIO_SECRET_KEY", "minioadmin")
LAKE_BUCKET = os.environ.get("LAKE_BUCKET", "olist-lake")

WAREHOUSE_HOST = os.environ.get("WAREHOUSE_HOST", "warehouse-db")
WAREHOUSE_PORT = int(os.environ.get("WAREHOUSE_PORT", "5432"))
WAREHOUSE_DB = os.environ.get("WAREHOUSE_DB", "olist")
WAREHOUSE_USER = os.environ.get("WAREHOUSE_USER", "olist")
WAREHOUSE_PASSWORD = os.environ.get("WAREHOUSE_PASSWORD", "olist")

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

# Arrow type family -> Postgres column type
def pg_type(arrow_type) -> str:
    import pyarrow as pa

    if pa.types.is_timestamp(arrow_type):
        return "timestamp"
    if pa.types.is_integer(arrow_type):
        return "bigint"
    if pa.types.is_floating(arrow_type):
        return "double precision"
    if pa.types.is_boolean(arrow_type):
        return "boolean"
    if pa.types.is_date(arrow_type):
        return "date"
    return "text"


def copy_table(conn, s3, table):
    dataset = ds.dataset(f"{LAKE_BUCKET}/bronze/{table}", filesystem=s3,
                         format="parquet")
    arrow_table = dataset.to_table()

    cols = [(name, pg_type(arrow_table.schema.field(name).type))
            for name in arrow_table.schema.names]
    col_defs = ", ".join(f'"{n}" {t}' for n, t in cols)
    col_names = ", ".join(f'"{n}"' for n, _ in cols)

    with conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS raw."{table}" CASCADE')
        cur.execute(f'CREATE TABLE raw."{table}" ({col_defs})')

        # stream the Arrow table through COPY in CSV form.
        # pyarrow's writer (not pandas) so integer columns with nulls stay
        # integers instead of becoming floats ("40.0" would break bigint).
        buf = io.BytesIO()
        pacsv.write_csv(
            arrow_table, buf,
            write_options=pacsv.WriteOptions(include_header=False),
        )
        buf.seek(0)
        cur.copy_expert(
            f'COPY raw."{table}" ({col_names}) FROM STDIN WITH (FORMAT csv)',
            buf,
        )
        cur.execute(f'SELECT COUNT(*) FROM raw."{table}"')
        rows = cur.fetchone()[0]
    conn.commit()
    return rows


def main():
    print(f"Lake:      {MINIO_ENDPOINT}/{LAKE_BUCKET}/bronze")
    print(f"Warehouse: {WAREHOUSE_HOST}:{WAREHOUSE_PORT}/{WAREHOUSE_DB} (schema: raw)\n")

    s3 = pafs.S3FileSystem(
        endpoint_override=f"http://{MINIO_ENDPOINT}",
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
    )
    conn = psycopg2.connect(
        host=WAREHOUSE_HOST, port=WAREHOUSE_PORT, dbname=WAREHOUSE_DB,
        user=WAREHOUSE_USER, password=WAREHOUSE_PASSWORD,
    )
    with conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS raw")
    conn.commit()

    start = time.time()
    for table in TABLES:
        t0 = time.time()
        rows = copy_table(conn, s3, table)
        print(f"[OK] raw.{table:<30} {rows:>10} rows  ({time.time() - t0:.1f}s)")

    conn.close()
    print(f"\nDone in {time.time() - start:.1f}s")


if __name__ == "__main__":
    main()
