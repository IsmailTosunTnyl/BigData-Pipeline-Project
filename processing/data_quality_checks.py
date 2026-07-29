"""
Phase 2 -- Deeper data-quality checks, beyond the full-row dropDuplicates()
and multiLine parsing fix already applied in processing/analysis.py.

processing/analysis.py catches (a) exact full-row duplicates and (b) the
order_reviews CSV parsing bug. It does NOT catch a duplicate primary key
where the *other* columns differ (e.g. the same order_item_id re-priced),
and it never checks that foreign keys actually resolve. This script runs
those checks against the cleaned Section-1 output, so it verifies what
ships downstream, not the raw CSVs.

Four checks:
1. PK-level duplicate check -- is each table's declared primary key
   actually unique, or are there rows sharing a PK with differing data?
2. Null profiling -- which columns have missing values, and how many?
3. Referential integrity -- do foreign keys in one table always resolve
   to a real row in the table they reference?
4. customer_id vs customer_unique_id -- Olist gives every *order* a new
   customer_id even when it's the same person ordering again. This
   check quantifies how many customer_id values collapse onto a single
   customer_unique_id, which is why dim_customer (Section 5) is keyed
   on customer_id (the FK actually used by fact_order_items) while
   customer_unique_id is carried as an attribute for repeat-customer
   analysis, not used as the join key.

Run inside the dev container, after processing/analysis.py has populated
hdfs://namenode:9000/olist/parquet:

    docker exec -it olist-dev python processing/data_quality_checks.py
"""

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SOURCE_DIR = "hdfs://namenode:9000/olist/parquet"
RESULTS_DIR = Path("/app/reports/data_quality_results")

# table_name -> primary key column(s)
PRIMARY_KEYS = {
    "orders": ["order_id"],
    "order_items": ["order_id", "order_item_id"],
    "order_payments": ["order_id", "payment_sequential"],
    "order_reviews": ["review_id"],
    "customers": ["customer_id"],
    "sellers": ["seller_id"],
    "products": ["product_id"],
    "category_translation": ["product_category_name"],
    # geolocation has no natural single-row PK (many lat/lng per zip
    # prefix is expected, not an error) -- intentionally excluded here,
    # see Section 1 of REPORT.md for how it's handled instead.
}

# (child table, child FK column, parent table, parent key column)
FOREIGN_KEYS = [
    ("order_items", "order_id", "orders", "order_id"),
    ("order_items", "product_id", "products", "product_id"),
    ("order_items", "seller_id", "sellers", "seller_id"),
    ("orders", "customer_id", "customers", "customer_id"),
    ("order_payments", "order_id", "orders", "order_id"),
    ("order_reviews", "order_id", "orders", "order_id"),
    ("products", "product_category_name", "category_translation", "product_category_name"),
]


def build_spark():
    return (
        SparkSession.builder
        .appName("olist-data-quality-checks")
        .master("spark://spark-master:7077")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def read(spark, table_name):
    return spark.read.parquet(f"{SOURCE_DIR}/{table_name}")


def save(name, pdf):
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    out_path = RESULTS_DIR / f"{name}.csv"
    pdf.to_csv(out_path, index=False)
    print(f"\n### {name}  ({len(pdf)} rows)")
    print(pdf.to_string(index=False))
    print(f"-> saved to {out_path}")


def check_pk_duplicates(tables):
    """For each table, does the declared PK actually identify one row?"""
    rows = []
    for table_name, pk_cols in PRIMARY_KEYS.items():
        df = tables[table_name]
        total = df.count()
        distinct_pk = df.select(*pk_cols).distinct().count()
        rows.append({
            "table": table_name,
            "primary_key": "+".join(pk_cols),
            "total_rows": total,
            "distinct_pk_values": distinct_pk,
            "pk_duplicate_rows": total - distinct_pk,
        })
    import pandas as pd
    return pd.DataFrame(rows)


def check_null_profile(tables):
    """Which columns have nulls, and what fraction of the table?"""
    rows = []
    for table_name, df in tables.items():
        total = df.count()
        if total == 0:
            continue
        exprs = [F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns]
        null_counts = df.select(*exprs).first().asDict()
        for col_name, null_count in null_counts.items():
            if null_count and null_count > 0:
                rows.append({
                    "table": table_name,
                    "column": col_name,
                    "null_count": null_count,
                    "total_rows": total,
                    "null_pct": round(null_count / total * 100, 2),
                })
    import pandas as pd
    return pd.DataFrame(rows).sort_values("null_pct", ascending=False) if rows else pd.DataFrame(
        columns=["table", "column", "null_count", "total_rows", "null_pct"]
    )


def check_referential_integrity(tables):
    """For each declared FK, how many distinct child-side values fail to
    resolve to the parent table (orphans)?"""
    rows = []
    for child_table, child_col, parent_table, parent_col in FOREIGN_KEYS:
        child_df = tables[child_table]
        parent_df = tables[parent_table]

        child_keys = child_df.select(child_col).where(F.col(child_col).isNotNull()).distinct()
        parent_keys = parent_df.select(parent_col).where(F.col(parent_col).isNotNull()).distinct()

        orphans = child_keys.join(
            parent_keys,
            child_keys[child_col] == parent_keys[parent_col],
            "left_anti",
        )
        orphan_count = orphans.count()
        total_child_keys = child_keys.count()

        rows.append({
            "relationship": f"{child_table}.{child_col} -> {parent_table}.{parent_col}",
            "distinct_child_keys": total_child_keys,
            "orphan_keys": orphan_count,
            "orphan_pct": round(orphan_count / total_child_keys * 100, 2) if total_child_keys else 0,
        })
    import pandas as pd
    return pd.DataFrame(rows)


def check_customer_id_vs_unique_id(customers):
    """Quantify the customer_id (per-order) vs customer_unique_id
    (per-person) distinction that drives the dim_customer key choice."""
    total_customer_id = customers.select("customer_id").distinct().count()
    total_unique_id = customers.select("customer_unique_id").distinct().count()

    repeat_customers = (
        customers.groupBy("customer_unique_id")
        .agg(F.countDistinct("customer_id").alias("num_customer_ids"))
        .filter(F.col("num_customer_ids") > 1)
    )
    repeat_count = repeat_customers.count()

    import pandas as pd
    summary = pd.DataFrame([{
        "distinct_customer_id": total_customer_id,
        "distinct_customer_unique_id": total_unique_id,
        "customer_unique_ids_with_multiple_customer_ids": repeat_count,
        "repeat_customer_pct_of_unique_ids": round(repeat_count / total_unique_id * 100, 2),
    }])
    top_repeat = (
        repeat_customers.orderBy(F.desc("num_customer_ids")).limit(10).toPandas()
    )
    return summary, top_repeat


def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    table_names = set(PRIMARY_KEYS) | {c for _, _, c, _ in FOREIGN_KEYS} | {c for c, *_ in FOREIGN_KEYS}
    tables = {name: read(spark, name) for name in table_names}

    save("01_pk_duplicates", check_pk_duplicates(tables))
    save("02_null_profile", check_null_profile(tables))
    save("03_referential_integrity", check_referential_integrity(tables))

    summary, top_repeat = check_customer_id_vs_unique_id(tables["customers"])
    save("04_customer_id_vs_unique_id_summary", summary)
    save("04_customer_id_vs_unique_id_top_repeat", top_repeat)

    spark.stop()


if __name__ == "__main__":
    main()
