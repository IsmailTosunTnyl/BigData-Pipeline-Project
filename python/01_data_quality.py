"""
Data quality assessment for the raw Olist CSVs.

Checks, per table:
  - row count vs. distinct primary key count (duplicate entities)
  - full-row duplicates
  - null counts on key columns
  - referential integrity gaps (orphan foreign keys)

Writes a markdown summary to reports/data_quality.md
"""
import duckdb
from pathlib import Path

RAW = Path(__file__).resolve().parent.parent / "data" / "raw"
OUT = Path(__file__).resolve().parent.parent / "reports" / "data_quality.md"

con = duckdb.connect()

TABLES = {
    "orders": ("olist_orders_dataset.csv", "order_id"),
    "order_items": ("olist_order_items_dataset.csv", None),  # composite key
    "payments": ("olist_order_payments_dataset.csv", None),  # composite key
    "reviews": ("olist_order_reviews_dataset.csv", "review_id"),
    "customers": ("olist_customers_dataset.csv", "customer_id"),
    "sellers": ("olist_sellers_dataset.csv", "seller_id"),
    "products": ("olist_products_dataset.csv", "product_id"),
    "category_translation": ("product_category_name_translation.csv", "product_category_name"),
}

lines = ["# Data Quality Report — Olist Raw Tables\n"]

lines.append("## 1. Row counts, primary-key duplicates, full-row duplicates\n")
lines.append("| Table | Rows | Distinct PK | PK Duplicates | Full-row duplicates |")
lines.append("|---|---:|---:|---:|---:|")

for name, (fname, pk) in TABLES.items():
    path = RAW / fname
    total = con.execute(f"select count(*) from read_csv_auto('{path}')").fetchone()[0]
    distinct_rows = con.execute(
        f"select count(*) from (select distinct * from read_csv_auto('{path}'))"
    ).fetchone()[0]
    full_dupe_rows = total - distinct_rows
    if pk:
        distinct_pk = con.execute(
            f"select count(distinct {pk}) from read_csv_auto('{path}')"
        ).fetchone()[0]
        pk_dupes = total - distinct_pk
    else:
        distinct_pk, pk_dupes = "n/a (composite)", "n/a"
    lines.append(f"| {name} | {total} | {distinct_pk} | {pk_dupes} | {full_dupe_rows} |")

# order_items composite key check: (order_id, order_item_id)
oi_path = RAW / "olist_order_items_dataset.csv"
oi_total = con.execute(f"select count(*) from read_csv_auto('{oi_path}')").fetchone()[0]
oi_distinct = con.execute(
    f"select count(*) from (select distinct order_id, order_item_id from read_csv_auto('{oi_path}'))"
).fetchone()[0]

pay_path = RAW / "olist_order_payments_dataset.csv"
pay_total = con.execute(f"select count(*) from read_csv_auto('{pay_path}')").fetchone()[0]
pay_distinct = con.execute(
    f"select count(*) from (select distinct order_id, payment_sequential from read_csv_auto('{pay_path}'))"
).fetchone()[0]

lines.append("\n## 2. Composite-key checks\n")
lines.append(f"- `order_items` grain (order_id, order_item_id): {oi_total} rows, {oi_distinct} distinct → "
              f"{oi_total - oi_distinct} duplicate composite keys")
lines.append(f"- `payments` grain (order_id, payment_sequential): {pay_total} rows, {pay_distinct} distinct → "
              f"{pay_total - pay_distinct} duplicate composite keys")

# customers: customer_id is unique per order, but customer_unique_id identifies the real person
cust_path = RAW / "olist_customers_dataset.csv"
cust_total = con.execute(f"select count(*) from read_csv_auto('{cust_path}')").fetchone()[0]
cust_unique_person = con.execute(
    f"select count(distinct customer_unique_id) from read_csv_auto('{cust_path}')"
).fetchone()[0]
lines.append(f"\n- `customers`: {cust_total} customer_id rows but only {cust_unique_person} distinct "
              f"`customer_unique_id` → {cust_total - cust_unique_person} rows belong to repeat customers "
              f"(customer_id is really an *order-level* surrogate, not a person-level key).")

# reviews: same order_id can have multiple review rows (resubmitted review)
rev_path = RAW / "olist_order_reviews_dataset.csv"
rev_total = con.execute(f"select count(*) from read_csv_auto('{rev_path}')").fetchone()[0]
rev_distinct_order = con.execute(
    f"select count(distinct order_id) from read_csv_auto('{rev_path}')"
).fetchone()[0]
lines.append(f"- `reviews`: {rev_total} rows but only {rev_distinct_order} distinct `order_id` → "
              f"{rev_total - rev_distinct_order} orders have more than one review row.")

# null checks on key business columns
lines.append("\n## 3. Null / missing-value checks on key columns\n")
lines.append("| Table.Column | Nulls | % of rows |")
lines.append("|---|---:|---:|")

null_checks = [
    ("orders", "order_id", "order_approved_at"),
    ("orders", "order_id", "order_delivered_carrier_date"),
    ("orders", "order_id", "order_delivered_customer_date"),
    ("products", "product_id", "product_category_name"),
    ("products", "product_id", "product_weight_g"),
    ("reviews", "review_id", "review_comment_message"),
]
path_map = {k: RAW / v[0] for k, v in TABLES.items()}
for table, _, col in null_checks:
    path = path_map[table]
    total = con.execute(f"select count(*) from read_csv_auto('{path}')").fetchone()[0]
    nulls = con.execute(
        f"select count(*) from read_csv_auto('{path}') where {col} is null"
    ).fetchone()[0]
    pct = 100 * nulls / total
    lines.append(f"| {table}.{col} | {nulls} | {pct:.1f}% |")

# referential integrity: order_items.order_id not in orders
oi_orphans = con.execute(
    f"""
    select count(*) from read_csv_auto('{oi_path}') oi
    where oi.order_id not in (select order_id from read_csv_auto('{RAW / "olist_orders_dataset.csv"}'))
    """
).fetchone()[0]

items_missing_product = con.execute(
    f"""
    select count(*) from read_csv_auto('{oi_path}') oi
    where oi.product_id not in (select product_id from read_csv_auto('{RAW / "olist_products_dataset.csv"}'))
    """
).fetchone()[0]

lines.append("\n## 4. Referential integrity\n")
lines.append(f"- order_items with `order_id` not present in orders: {oi_orphans}")
lines.append(f"- order_items with `product_id` not present in products: {items_missing_product}")

# category translation coverage
cat_path = RAW / "product_category_name_translation.csv"
prod_path = RAW / "olist_products_dataset.csv"
uncovered = con.execute(
    f"""
    select count(distinct p.product_category_name) from read_csv_auto('{prod_path}') p
    where p.product_category_name is not null
      and p.product_category_name not in (select product_category_name from read_csv_auto('{cat_path}'))
    """
).fetchone()[0]
lines.append(f"- product categories in `products` with no English translation row: {uncovered}")

OUT.write_text("\n".join(lines) + "\n")
print("\n".join(lines))
print(f"\nWritten to {OUT}")
