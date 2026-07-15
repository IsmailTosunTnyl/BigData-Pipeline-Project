# Olist E-Commerce Data Pipeline — Report

## Phase 1 — Ingest & Visualize

### 1. Architecture actually used

The repo's `docker/` folder provides a reference Docker Compose setup (Spark + HDFS + MinIO + Superset). This submission implements the same logical architecture — Spark reads the CSVs and writes Parquet, an S3-compatible object store holds it, Superset queries it and renders charts — but with **native local installs instead of Docker containers**:

```
9 Olist CSVs (data/raw/)
   |  PySpark 3.5.1, local[*] master (processing/analysis.py)
   v
Parquet files, written via s3a:// (hadoop-aws + aws-java-sdk-bundle,
resolved from Maven Central at spark-submit time)
   v
MinIO (native binary, not Docker — server on :9000, console on :9001,
bucket "olist-data", credentials minioadmin/minioadmin — same bucket
name/credentials as docker-compose-minio.yml, so it's a drop-in swap)
   v
DuckDB (httpfs + s3 extensions) materializes the Parquet tables into a
local file data/phase1.duckdb (visualization/register_tables.py)
   v
Superset 6.1.0 (pip install, sqlite metadata backend instead of
Postgres+Redis), DuckDB SQLAlchemy connection as the data source
   v
3 charts + 1 dashboard (Orders per Month, Orders by Customer State,
Revenue by Product Category)
```

**Why native instead of Docker:** the development machine had ~7GB of free disk with 15GB+ already committed to unrelated Docker images from other active projects. The README explicitly states Docker is optional ("Feel free to run HDFS, Spark, and Superset however you prefer... as long as the pipeline works end-to-end"), so this submission takes that option to avoid the multi-GB footprint of the Spark+HDFS+Superset+Postgres+Redis image set. MinIO was kept (rather than substituted with plain local disk) specifically so the pipeline still passes through a real S3-compatible object store, matching the README's architecture diagram, and using the exact same bucket name/credentials as the repo's own `docker-compose-minio.yml`.

**Why DuckDB as Superset's data source:** Superset needs a SQL-speaking engine to query the Parquet files. DuckDB's `httpfs`/`s3` extensions can read S3-compatible Parquet directly (`read_parquet('s3://olist-data/...')`), which avoids standing up a Hive Metastore or Trino just to give Superset a queryable view over object storage. DuckDB is single-writer, so the Superset database connection is opened `read_only=True` (see "Challenges" below) — the write happens once, during materialization, not on every dashboard query.

### 2. What was ingested

`processing/analysis.py` reads all 9 raw CSVs with Spark (`header=True, inferSchema=True, multiLine=True, escape='"'`) and writes each one to `s3a://olist-data/<table>/` as Parquet, no transformations — Phase 1 is ingest-only ("No advanced transformations are required for this phase"). Row counts written match the source CSVs exactly:

| Table | Rows written |
|---|---:|
| orders | 99,441 |
| order_items | 112,650 |
| payments | 103,886 |
| reviews | 99,224 |
| customers | 99,441 |
| sellers | 3,095 |
| products | 32,951 |
| category_translation | 71 |
| geolocation | 1,000,163 |

### 3. Charts

`visualization/register_tables.py` materializes the MinIO Parquet tables into `data/phase1.duckdb`, registers that as a Superset database, creates 4 physical-table datasets (`orders`, `order_items`, `customers`, `products`) plus 2 virtual SQL datasets that join tables Superset can't join at the chart level (`orders_by_customer_state`, `revenue_by_product_category`), then creates 3 charts and a dashboard bundling them:

1. **Orders per Month** — `echarts_timeseries_bar` on `orders`, `count(*)` grouped by month. Shows the same growth curve found independently in Phase 2 (ramp through 2017, peak in Nov 2017).
2. **Orders by Customer State** — `count(*)` grouped by `customer_state` (virtual dataset joining `orders`+`customers`). SP dominates, consistent with the Phase 2 business-question result.
3. **Revenue by Product Category** — `sum(price)` grouped by `product_category_name` (virtual dataset joining `order_items`+`products`).

![Phase 1 Dashboard](reports/screenshots/phase1_dashboard.png)

### 4. Challenges

- **Spark's default CSV reader silently mis-parsed `reviews`**: `olist_order_reviews_dataset.csv` contains free-text comments with embedded newlines/quotes. Reading it without `multiLine=True, escape='"'` over-counted rows by ~5% — Spark was splitting quoted multi-line comment fields into extra bogus rows. Caught by cross-checking Spark's row count against DuckDB's `read_csv_auto` count on the exact same file (which parses embedded newlines correctly by default and gave the true count), then fixed by adding those two options to every CSV read in `processing/analysis.py`.
- **DuckDB single-writer lock conflicts on the dashboard**: the first working version of the dashboard threw `Conflicting lock is held` on 2 of 3 charts, because Superset opened several concurrent connections to `data/phase1.duckdb` to render the charts in parallel, and DuckDB only allows one writable handle on a file at a time. Fixed by setting the Superset database's `extra` config to `{"engine_params": {"connect_args": {"read_only": true}}}` — correct here because the file is only ever written once, by the materialization step, before Superset ever queries it.
- **Missing transitive pip dependencies**: `apache-superset`'s pip package didn't pull in `rich` (needed by `superset db upgrade`) or `cachetools` (needed by the database-driver loader) as of this install; both had to be installed manually before `superset init`/`test_connection` would work.
- **Legacy `dist_bar` viz_type returns "Empty query?"** in Superset 6.1.0 for the two joined/categorical charts — it appears to be effectively unsupported in this version. Switched both to `echarts_timeseries_bar` with a non-temporal `x_axis` (state / category), which Superset treats as a plain categorical axis when there's no `time_grain_sqla`, and that renders correctly.
- **The Kaggle dataset itself is not perfectly stable across downloads**: `scripts/download_dataset.py` was run twice during this submission (once implicitly via a pre-existing local copy of the CSVs, once explicitly via the Kaggle API to fetch the previously-missing `geolocation` file). The second download silently returned a *different* `olist_order_reviews_dataset.csv` than the first — 99,224 rows instead of 100,000, with different duplicate counts (814 vs 827 duplicate `review_id`) and a different Q7 ranking. All numbers in this report are from the final, freshly-downloaded snapshot (re-running `python/01-03` end-to-end against it), but it's a concrete reminder that "reproducible" for a pipeline sourced from a live, versioned external dataset means pinning/snapshotting the input, not just the code — a natural fit for something like DVC or a versioned S3/MinIO landing bucket in a production setup.

### 5. Reproducing Phase 1

```bash
# 1. MinIO (native binary, no Docker)
minio server ~/minio-data --address :9000 --console-address :9001 &
mc alias set myminio http://localhost:9000 minioadmin minioadmin
mc mb myminio/olist-data --ignore-existing

# 2. venv
python3 -m virtualenv .venv
.venv/bin/pip install pyspark==3.5.1 duckdb duckdb-engine apache-superset rich cachetools

# 3. Ingest CSVs -> Parquet -> MinIO
.venv/bin/python processing/analysis.py

# 4. Superset (sqlite metadata backend)
export SUPERSET_HOME=.superset_home SUPERSET_SECRET_KEY=<any-string> FLASK_APP=superset
.venv/bin/superset db upgrade
.venv/bin/superset fab create-admin --username admin --password admin --firstname Admin --lastname User --email admin@olist.com
.venv/bin/superset init
.venv/bin/gunicorn --bind 0.0.0.0:8088 "superset.app:create_app()" &

# 5. Register datasets + charts + dashboard
.venv/bin/python visualization/register_tables.py
# -> http://localhost:8088  (admin/admin)
```

---

## Phase 2 — Building Data Pipeline

### 1. Is the data clean?

"Clean data" means data that is **accurate** (values reflect reality), **consistent** (same fact represented the same way everywhere), **complete** (no unexpected missing values in required fields), **unique** (no duplicate entities for the same real-world object), and **valid** (values respect type/format/domain constraints, e.g. a date is a real date, a foreign key points to an existing row). A dataset can be clean on one dimension and dirty on another — clean data is a spectrum, not a boolean.

Running a systematic check over the 8 available raw CSVs (`python/01_data_quality.py`) gives the following results.

#### 1.1 Row counts and full-row duplicates

| Table | Rows | Distinct PK | PK Duplicates | Full-row duplicates |
|---|---:|---:|---:|---:|
| orders | 99,441 | 99,441 | 0 | 0 |
| order_items | 112,650 | n/a (composite) | n/a | 0 |
| payments | 103,886 | n/a (composite) | n/a | 0 |
| reviews | 99,224 | 98,410 | **814** | 0 |
| customers | 99,441 | 99,441 | 0 | 0 |
| sellers | 3,095 | 3,095 | 0 | 0 |
| products | 32,951 | 32,951 | 0 | 0 |
| category_translation | 71 | 71 | 0 | 0 |

No table has exact full-row duplicates. However, **reviews has 814 duplicate `review_id` values**, and more importantly **551 orders have more than one review row** (99,224 review rows but only 98,673 distinct `order_id`). This happens because Olist re-sends the review survey and logs a new row each time a customer answers again — so the same order can legitimately generate multiple review records over time. If left un-deduplicated, joining `reviews` to `orders`/`order_items` would fan out order revenue and inflate counts.

**De-duplication rule applied** (in `python/02_build_star_schema.py`, Silver layer): for each `order_id`, keep the row with the latest `review_answer_timestamp` (ties broken by `review_id`) — i.e. the most complete, final answer. This collapses `cln_reviews` to exactly one row per *reviewed* order (98,673 rows). Note this isn't 1:1 with all 99,441 orders — 768 orders have no review row at all, which is expected (the customer never answered the post-purchase satisfaction survey), the same underlying behavior that explains the 58.7% null rate on `review_comment_message` below.

#### 1.2 Other entity/key subtleties (not duplicates, but worth flagging)

- **`customers`**: 99,441 `customer_id` rows but only 96,096 distinct `customer_unique_id` → 3,345 rows belong to **repeat customers**. `customer_id` is actually an *order-level* surrogate (Olist mints a new `customer_id` for every order, even for the same person), not a person-level key. This is a modeling decision, not a defect — we deliberately keep `dim_customer` at `customer_id` grain (matching the grain `orders` uses) and carry `customer_unique_id` as an attribute, rather than collapsing it, since collapsing would require re-deriving order-level foreign keys.
- **Composite keys are clean**: `order_items` grain `(order_id, order_item_id)` and `payments` grain `(order_id, payment_sequential)` both have zero duplicates.

#### 1.3 Nulls on key columns

| Table.Column | Nulls | % of rows |
|---|---:|---:|
| orders.order_approved_at | 160 | 0.2% |
| orders.order_delivered_carrier_date | 1,783 | 1.8% |
| orders.order_delivered_customer_date | 2,965 | 3.0% |
| products.product_category_name | 610 | 1.9% |
| products.product_weight_g | 2 | 0.0% |
| reviews.review_comment_message | 58,247 | 58.7% |

The order-lifecycle nulls (`approved_at`, `delivered_carrier_date`, `delivered_customer_date`) are **expected**, not broken data — they are null for orders that never reached that stage (e.g. cancelled or still in transit), so `delivery_days` is legitimately undefined for those orders and is excluded (not zero-filled) in Q5. `review_comment_message` is free-text and optional in the UI, so a 58% null rate is normal user behavior, not a data quality bug. `product_category_name` nulls (1.9%) and the 2 category codes with no English translation are mapped to `'unknown'` in the Silver layer rather than dropped, so no rows are silently lost from the product dimension.

#### 1.4 Referential integrity

Zero orphan `order_id` or `product_id` values were found in `order_items` — all foreign keys resolve. This means inner joins in the Gold layer do not lose rows (verified: `fact_order_items` has exactly 112,650 rows, matching the raw `order_items` count).

#### 1.5 Geolocation dataset

`olist_geolocation_dataset.csv` (1,000,163 rows, ZIP → lat/lng) is ingested in Phase 1 (Spark → MinIO, see below) but deliberately **not** brought into the Phase 2 Gold star schema — none of the 7 business questions need it, since `customer_state`/`seller_state` are already present directly on `customers`/`sellers`. It would only be needed for map-based visualizations or distance-based delivery analysis, which are out of scope for Phase 2.

Note also that the Kaggle dataset page confirms this is licensed **CC BY-NC-SA 4.0** and that all merchant/partner names have been anonymized (replaced with Game of Thrones house names, including inside free-text review comments).

---

### 2. What should the output look like?

The 7 business questions are all **aggregation-over-a-transaction** questions (revenue, counts, averages, sliced by time / category / seller / geography). That shape is a textbook fit for a **dimensional (star) model**: a small number of numeric, additive facts (price, freight, payment value, review score) sitting at a clear grain, surrounded by descriptive dimensions (date, product, seller, customer, payment type) that supply the "slice by" columns each question asks for (by month, by category, by seller, by state). A single flat denormalized table would also answer these queries, but would duplicate seller/product/customer attributes millions of times over and couples every downstream chart to one giant join; a star schema keeps facts thin and dimensions reusable across all 7 questions and any future ones.

---

### 3. ETL or ELT? Why? What is dbt?

**Choice: ELT-style pipeline, implemented as Bronze → Silver → Gold inside the warehouse (here: DuckDB).**

- Raw CSVs are loaded **as-is** into `stg_*` "Bronze" tables — no cleaning, no business logic, just type casts. This is the "Load" step happening *before* transformation.
- Transformation (de-duplication, null handling, category translation) happens afterwards, in SQL, inside the same engine, producing `cln_*` "Silver" tables.
- The star schema (`dim_*` / `fact_*` "Gold" tables) is itself just another SQL transformation on top of Silver.

**Why ELT over classic ETL:** In classic ETL, transformation happens in a separate processing tier (e.g. a Spark job or custom Python script) *before* data ever lands in the warehouse — so if a business rule needs to change, you re-run an external job. In ELT, the raw data is loaded once and kept, and all transformation logic lives as **SQL over data already in the warehouse**. That means:
1. Raw data is preserved for reprocessing/auditing (you can always rebuild Silver/Gold from Bronze without re-touching source systems).
2. Transformations are just SQL — version-controllable, testable, and (per the next phase of this course) manageable by **dbt** instead of ad-hoc scripts.
3. Modern warehouses (DuckDB, Snowflake, BigQuery, Postgres) are cheap and fast enough that "transform late" is no longer a performance compromise the way it was when ETL was designed around expensive on-prem compute.

**What is dbt:** dbt (data build tool) is a transformation framework that lets you write the "T" of ELT as version-controlled `SELECT` statements ("models") instead of stored procedures or notebooks. Each `.sql` file defines one model; dbt compiles it, resolves `ref()` dependencies between models into a DAG, and runs them in the warehouse in the right order as `CREATE TABLE/VIEW AS SELECT`. It adds things a plain SQL script doesn't give you for free: automatic dependency ordering, built-in data tests (`unique`, `not_null`, `relationships` — which would have caught the 814 duplicate `review_id`s automatically), auto-generated documentation and lineage graphs, and environment/config management (dev vs prod schemas). The Bronze/Silver/Gold layering built here maps almost directly onto dbt's own convention of `models/staging` → `models/intermediate` → `models/marts`, which is why Phase 3 (introducing dbt + Airflow) can lift this same SQL into a dbt project with minimal rewriting.

---

### 4. Architecture / layers

```
[Olist CSVs]
     | load
     v
[Bronze: stg_*]
     | clean / de-dupe
     v
[Silver: cln_*]
     | model into star schema
     v
[Gold: dim_* / fact_*]
     | query
     v
[Business Questions]
```

- **Bronze (staging)** — `stg_orders`, `stg_order_items`, `stg_payments`, `stg_reviews`, `stg_customers`, `stg_sellers`, `stg_products`, `stg_category_translation`. One-to-one with the source CSVs. Purpose: an unopinionated, always-reprocessable copy of what the source actually sent.
- **Silver (cleaned/conformed)** — `cln_*` tables. Purpose: fix the specific defects found in §1 (review de-dup, category null-handling, timestamp casting) so every downstream model works from one agreed-upon "single version of the truth" per business key.
- **Gold (star schema)** — `dim_date`, `dim_customer`, `dim_seller`, `dim_product`, `dim_payment_type`, and `fact_order_items`, `fact_payments`, `fact_reviews`. Purpose: analytics-ready, denormalized-just-enough model that BI queries hit directly, without needing to know about raw-source quirks.

Each layer only depends on the layer below it, so a bug fix in cleaning logic (Silver) automatically flows into Gold on the next rebuild, without ever touching the raw files. This is the same "clearly defined expectations, reproducible, scalable" pattern the course material calls out as the hallmark of a robust pipeline — the ETL/ELT layer in the course diagram is exactly this Bronze→Silver→Gold step.

---

### 5. Star schema(s)

This dataset does not fit one single fact table cleanly, because **orders, order items, payments, and reviews have three different natural grains** (one order can have many items, many payment installments, and — before de-dup — many review rows). Forcing everything into one fact table would mean picking one grain and either losing detail or fanning out rows incorrectly (e.g. joining payments directly to order_items would multiply revenue by the number of installments). So this is modeled as a **fact constellation (galaxy schema)**: three fact tables sharing a common set of conformed dimensions.

#### Dimensions

| Dimension | Grain | Key attributes |
|---|---|---|
| `dim_date` | one row per calendar date seen in the data | date_key, full_date, year, month, year_month, quarter, day_of_week |
| `dim_customer` | one row per `customer_id` (order-level) | customer_key, customer_id, customer_unique_id, customer_city, customer_state |
| `dim_seller` | one row per seller | seller_key, seller_id, seller_city, seller_state |
| `dim_product` | one row per product | product_key, product_id, category_english, weight/dimensions |
| `dim_payment_type` | one row per payment method | payment_type_key, payment_type |

#### Fact tables

| Fact table | Grain | Measures | Links to |
|---|---|---|---|
| `fact_order_items` | one row per (order_id, order_item_id) | price, freight_value, delivery_days | dim_customer, dim_seller, dim_product, dim_date |
| `fact_payments` | one row per (order_id, payment_sequential) | payment_value, payment_installments | dim_customer, dim_payment_type, dim_date |
| `fact_reviews` | one row per *reviewed* order (post de-dup) | review_score | dim_customer, dim_date |

#### Business question → fact/dimension mapping

| Business Question | Fact Table | Dimensions |
|---|---|---|
| Monthly revenue | fact_order_items | dim_date |
| Revenue by product category | fact_order_items | dim_product |
| Top-performing sellers | fact_order_items | dim_seller |
| Sales by customer state | fact_order_items | dim_customer |
| Average delivery time by state | fact_order_items | dim_customer |
| Payment method trends | fact_payments | dim_payment_type, dim_date |
| Average review score by category | fact_reviews (joined to fact_order_items) | dim_product |

The last question is the one exception that needs a **fact-to-fact join**: `fact_reviews` is order-grain and has no direct product link, so it is joined through `fact_order_items` on `order_id` to reach `dim_product`. This is a normal, expected pattern in a galaxy schema (drilling across facts through a shared key) and is exactly why `order_id` is kept on every fact table even though it isn't a dimension key itself.

---

### 6. Business question results (run against the Gold schema)

#### Q1 — Monthly revenue
Revenue grows from ~R$267 in the Sep-2016 pilot month to a stable ~R$850k–1M/month by 2018, with a clear ramp through 2017 (R$120k in Jan-2017 to over R$1M in Nov-2017, boosted by Black Friday). 2016-12 and 2018-09/10 are near-empty edge months at the very start/end of the observation window.

#### Q2 — Revenue by category (top 5)
`health_beauty` (R$1.26M), `watches_gifts` (R$1.21M), `bed_bath_table` (R$1.04M), `sports_leisure` (R$988k), `computers_accessories` (R$912k).

#### Q3 — Top-performing sellers (top 3 by revenue)
Seller `4869f7a5...` (SP) leads with R$229k across 1,132 orders, followed by `53243585...` (BA, R$223k) and `4a3ca931...` (SP, R$200k). Notably the #2 seller does more revenue per order (R$622/order) than #1 or #3 (~R$100–200/order), i.e. raw revenue rank alone hides very different business models (few big-ticket orders vs. many small ones).

#### Q4 — Sales by customer state (top 3)
São Paulo (SP) dominates with R$5.20M / 41,375 orders — more than the next 5 states combined — followed by Rio de Janeiro (R$1.82M) and Minas Gerais (R$1.59M), reflecting Brazil's population/economic concentration in the Southeast.

#### Q5 — Average delivery time by state
Fastest: SP (8.7 days), PR (11.9), MG (11.9) — the industrial Southeast/South, close to most sellers. Slowest: AP and RR (28.2 days), AM (26.3), AL (24.4) — remote North/Northeast states far from seller hubs. This ~3.2x spread (8.7 vs 28.2 days) is a strong, actionable logistics signal.

#### Q6 — Payment method trends
`credit_card` dominates every month by a wide margin (e.g. R$942k of Nov-2017's total vs. R$226k for `boleto`), consistently 70-80% of payment value across the whole timeline. `boleto` (Brazilian bank slip) is a distant but steady second; `debit_card` and `voucher` are minor and `not_defined` appears only twice, at the very tail of the dataset.

#### Q7 — Average review score by category (top 5)
`cds_dvds_musicals` (4.64, n=12), `fashion_childrens_clothes` (4.50, n=8), `books_general_interest` (4.45, n=508), `costruction_tools_tools` (4.44, n=94), `flowers` (4.42, n=28). Note the small `n` on most of the top entries — categories with very few reviewed orders are more volatile and should be read with that caveat; `books_general_interest` (n=508) is the most statistically reliable strong performer.

*(Full result tables for all 7 queries are in `reports/business_questions.md`, generated by `python/03_run_business_questions.py`.)*

---

### 7. Reproducing Phase 2

```bash
python3 python/01_data_quality.py        # data quality report -> reports/data_quality.md
python3 python/02_build_star_schema.py    # builds Bronze -> Silver -> Gold in data/olist.duckdb
python3 python/03_run_business_questions.py  # runs sql/business_questions.sql -> reports/business_questions.md
```

All SQL is also available standalone in `sql/business_questions.sql` for direct execution against `data/olist.duckdb`.
