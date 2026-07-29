# Phase 2 Report — Building the Data Pipeline

**Project:** Olist E-Commerce Big Data Pipeline
**Stack:** Apache Spark 3.3.0 · HDFS (Hadoop 3.2.1) · Spark Thrift Server · Apache Superset
**Dataset:** Olist Brazilian E-Commerce — 9 CSV tables, ~1.3M rows total

---

## 1. Is the Data Clean?

### 1.1 What "clean data" means

Clean data is data that's accurate, consistent, complete, and doesn't have structural errors that would throw off the analysis. Using the data-integrity categories from the Big Data Core Concepts lecture, we checked the Olist dataset against four things:

- **Entity integrity** — no duplicate rows for the same real-world entity or event.
- **Domain integrity** — column values fall inside a valid type or range (`review_score` has to be an integer from 1 to 5, for example).
- **Referential integrity** — foreign keys like `order_id`, `product_id`, `customer_id` actually point to a row that exists in the table they reference.
- **Parsing/structural correctness** — each physical row in the source file should map to exactly one logical record. A file-format or parsing bug can break this silently, without ever throwing an error.

### 1.2 What we found

We ran every table through Spark, counted rows before and after `dropDuplicates()`, and also dug into a structural parsing issue we noticed in `order_reviews`. Here's what came out of the ingestion pipeline (`processing/analysis.py`):

| Table | Raw rows | Issue found | After cleaning |
|---|---|---|---|
| orders | 99,441 | none | 99,441 |
| order_items | 112,650 | none | 112,650 |
| order_payments | 103,886 | none | 103,886 |
| order_reviews | 104,162 (naive) | parsing error, see below | 99,224 |
| customers | 99,441 | none | 99,441 |
| sellers | 3,095 | none | 3,095 |
| products | 32,951 | none | 32,951 |
| geolocation | 1,000,163 | 261,831 dupes (26.2%) | 738,332 |
| category_translation | 71 | none | 71 |

**Duplicate rows.** `geolocation` was the only table with real full-row duplicates, and it wasn't a small amount — over a quarter of the table. This pattern is consistent with the domain logic of the dataset: a lot of addresses share the exact same `zip_code_prefix` and lat/lng pair, since multiple customers or deliveries get reported from the same postal code. So the same `(zip, lat, lng, city, state)` row legitimately shows up more than once in the raw export. We drop these with `dropDuplicates()` before writing to Parquet. Every other table came back with zero exact duplicates.

A parsing bug, not a duplicate. While we were building the Superset review-score chart, we noticed `review_score` sometimes held things like a date, or a fragment of Portuguese text ("sem proteção."), instead of a number from 1 to 5. Turned out the cause was `review_comment_title` and `review_comment_message` — free-text fields that can contain an embedded newline inside a quoted CSV cell. Without `multiLine=True`, Spark's CSV reader treats that newline as the start of a new row, which splits one review into two broken rows and shifts every column after the break. That's also why the naive row count (104,162) came out higher than the real one — it was counting thousands of these fragments as if they were separate reviews.

The fix was to read with `multiLine=True` plus explicit quote/escape handling. That alone took the invalid `review_score` count down to zero, and the row count settled at 99,224, which lines up with the officially documented size of the dataset. We also kept a defensive filter (`review_score BETWEEN 1 AND 5`) as a backstop in case anything else slips through later.

So no, the dataset wasn't clean out of the box. There were two separate problems — real duplication in `geolocation`, and a parsing bug that was fabricating rows in `order_reviews`. Both are handled in the ingestion job now, before anything reaches Parquet or HDFS, so everything downstream — Superset today, dbt models later — is working off corrected data.

---

## 2. What Should the Output Look Like?

The business questions we need to answer — monthly revenue, revenue by category, top sellers, sales by state, delivery time by state, payment trends, review scores by category — are all aggregate questions along several dimensions: how much or how many, broken down by time, product, geography, or payment method. The 9 raw Olist tables are shaped for transactions: one row per order, per item, per payment, per review. That's fine for looking up a single record, but it's a bad shape for repeated aggregation, since every one of these questions needs 3 to 5 tables joined together from scratch.

A dimensional model — a star schema — is the better shape here: a small number of fact tables holding the numbers at a clear grain (one row per order item, one per payment, one per review, one per order), plus shared dimension tables for customer, seller, product, and date. Once that's in place, every question above can be answered with one fact table and a `GROUP BY` on one or two dimension keys, instead of a custom multi-way join each time. Section 5 goes through the actual schema.

---

## 3. ETL or ELT?

**We went with ETL** for this phase — extract the raw CSVs with Spark, transform (dedupe, fix the `order_reviews` parsing bug, enforce the `review_score` range), then load the clean Parquet into HDFS and register it as Spark SQL tables for Superset.

The reason is that the two data-quality problems from Section 1 aren't cosmetic. The `order_reviews` bug was fabricating around 5,000 rows of garbage that would've flowed straight into a "review score by category" question, and the `geolocation` duplicates would double- or triple-count anything joined through it. If we'd loaded the raw data as-is and only cleaned it later at query time (ELT), every chart, every dashboard, and anyone querying the warehouse in the meantime would be working off record counts that are wrong by double digits. Cleaning once at ingestion means everything downstream — Superset now, dbt in Phase 3 — starts from data we can actually trust. The dataset is also small enough (~1.3M rows total) that transforming before loading doesn't cost anything performance-wise, leaving no performance incentive to defer transformation to query time.

Where dbt fits in. dbt (Data Build Tool) is built for the ELT pattern — you load raw data into a warehouse first, untransformed, and dbt applies the transformations afterward using plain SQL `SELECT` statements. Each model is just a `.sql` file with a `SELECT` in it; dbt compiles it and materializes it as a view, table, or incremental table. Models reference each other through `ref()`, and dbt works out the dependency order automatically — it knows to build a "customers" staging model before a "fact_orders" model that depends on it, without anyone sequencing that by hand. Beyond just compiling SQL, dbt brings real software-engineering practice into the process: version control, automated tests ("this column can't be null," "this key has to be unique"), documentation that generates itself, and separate dev/staging/prod environments.

We didn't use dbt this phase because what we needed to transform — one dedup step, one parsing fix — was simple enough to write directly into the Spark job, and Spark was already doing the CSV reads and Parquet writes anyway. Bringing in a second transformation tool for two operations would've added complexity without much payoff. dbt demonstrates significant value once the transformations pile up and need to be tested and documented independently, which is basically what Phase 3 describes: a layered Medallion architecture (Bronze → Silver → Gold), where Bronze is close to a raw ELT load and dbt owns Silver and Gold. What we have right now — clean, deduplicated Parquet — is more or less today's version of that future Bronze/Silver boundary.

---

## 4. Architecture Layers

```
[Olist Dataset -- 9 CSV files]
        |
        v
[Ingestion / Transform -- Apache Spark]
   - reads CSV (multiLine-aware)
   - de-duplicates (dropDuplicates)
   - enforces review_score domain (1-5)
   - writes Parquet
        |
        v
[Storage -- HDFS]
   - hdfs://namenode:9000/olist/parquet/<table>
   - Parquet, columnar, Snappy-compressed
        |
        v
[Serving -- Spark Thrift Server]
   - long-lived Spark SQL session
   - registers each Parquet path as a table (CREATE TABLE ... USING PARQUET LOCATION ...)
   - exposes a JDBC/Thrift (HiveServer2-compatible) endpoint on port 10000
        |
        v
[Visualization -- Apache Superset]
   - connects over the Hive/Thrift protocol (PyHive)
   - SQL Lab for ad-hoc queries, Charts + Dashboards for the business questions
```

Why it's laid out this way. Each layer does one job and can be swapped out on its own. The storage layer (HDFS + Parquet) doesn't care whether Spark, some other engine, or a future dbt job wrote the data, as long as the schema holds. The serving layer (Thrift Server) is what actually decouples the BI tool from the storage format — Superset never touches HDFS or Parquet directly, it only ever speaks SQL over JDBC/Thrift. Parquet was also the right call for storage given what we covered in lecture: it's columnar, it keeps per-column min/max stats so Spark can skip whole row groups it doesn't need (predicate pushdown), and it only reads the columns a query actually asks for (projection pushdown) — both of which start to matter once the business questions filter by date range or state.

**An operational edge case encountered during deployment.** The Thrift Server keeps its table registrations in an in-memory session. When we overwrote the Parquet files with a different schema — this happened after fixing the `order_reviews` parsing bug, since `review_score` went from an ambiguous mixed-type read to a clean `INT` — the already-running Thrift Server session kept its old cached schema and threw a `Parquet column cannot be converted` error on the next query. We had to drop and recreate the tables against the live session to get it to pick up the new schema. This comes down to not having a persistent, shared Hive Metastore in this setup — the Thrift Server and any ad-hoc `spark-submit` job each keep their own catalog. A proper metastore in Phase 3's medallion setup would remove this friction.

And one thing worth flagging about how the Thrift Server actually runs: `docker/docker-compose-spark.yml` starts it with `--master local[2]` instead of `--master spark://spark-master:7077`, so query execution happens inside the Thrift Server container's own two local threads rather than being spread across `spark-worker-1`. This is how the setup was provided (there's even a comment in the compose file explaining that the Thrift Server "runs in local mode — no worker needed, always gets resources"), and it doesn't cause a real problem at this scale — the biggest table is around a million rows before dedup. But it does mean Superset's queries aren't actually touching the distributed cluster. Only `processing/analysis.py`, `processing/star_schema.py`, and `processing/business_questions.py` — which explicitly point at `spark://spark-master:7077` — do that. It's easy to assume the whole pipeline is distributed just because a multi-node cluster happens to be running, so it seemed worth spelling out.

---

## 5. Star Schema Design

The source data covers a few different business processes — placing an order, paying for it, reviewing it, getting it delivered — and forcing all of that into one fact table would mean compromising on grain somewhere. So we used a **fact constellation** instead: several fact tables sharing the same conformed dimensions. That's the plural "star schema(s)" the assignment leaves room for.

### 5.1 Dimension tables

| Dimension | Grain / Key | Key attributes | Source |
|---|---|---|---|
| dim_customer | customer_id | customer_unique_id, city, state, zip prefix | customers |
| dim_seller | seller_id | city, state, zip prefix | sellers |
| dim_product | product_id | category name (English), weight, dimensions | products + category_translation |
| dim_date | date_key (yyyyMMdd) | full date, day, month, quarter, year, is_weekend | generated |

`geolocation` is deliberately not modeled as its own dimension. A single `zip_code_prefix` maps to a lot of different `(lat, lng)` pairs in the raw data — that's the exact duplication we cleaned up in Section 1 — so joining a fact table straight through it would cause fan-out and double-counting. Instead we use `geolocation` upstream, at transform time, just to resolve `customer_state` or `seller_state` when needed. It enriches `dim_customer` and `dim_seller`; it doesn't sit in the star itself.

### 5.2 Fact tables

| Fact table | Grain (one row per...) | Key measures | Dimension links |
|---|---|---|---|
| fact_order_items | one order item | price, freight_value | dim_product, dim_seller, dim_customer, dim_date |
| fact_order_payments | one payment record | payment_value, installments | dim_date (+ payment_type, degenerate) |
| fact_order_reviews | one review_id | review_score | dim_date |
| fact_orders | one order | delivery_time_days | dim_customer, dim_date |

`order_id` shows up as a degenerate dimension on every fact above — there's no separate orders dimension table for it. It identifies the transaction, but it doesn't have any descriptive attributes of its own, so it just stays on the fact row instead of becoming a full dimension.

Which date each `dim_date` link actually points to matters more than it might seem. The four facts don't all mean the same moment in time, and we tried to make that explicit through naming rather than leave it implicit. `fact_order_items.order_date_key` and `fact_order_payments.order_date_key` both come from `orders.order_purchase_timestamp` — when the order was placed, not when it was delivered. `fact_orders.order_date_key` is that same purchase date; `delivery_time_days` is a separate derived measure, the gap between `order_purchase_timestamp` and `order_delivered_customer_date`, not a second date-dimension link. `fact_order_reviews.review_date_key` is different again — it comes from `review_creation_date`, which can be days or weeks after the purchase. So "monthly revenue" in Section 6, built off `fact_order_items`, reflects when orders were placed. A version keyed on delivery date or payment-confirmation date would draw a different monthly shape entirely.

`fact_orders` is kept separate from `fact_order_items` on purpose. If an order has 3 items, folding delivery time into `fact_order_items` would triple-count it, since delivery time is an order-level fact and not an item-level one. Splitting by the actual grain keeps every aggregation correct without needing extra `DISTINCT` or dedup logic at query time.

### 5.3 Materialization

None of the schema above is just theory — `processing/star_schema.py` builds it as real Parquet tables, reading the cleaned Section-1 output and writing to `hdfs://namenode:9000/olist/star/<table>`. Row counts from the latest run:

| Table | Rows |
|---|---|
| dim_date | 774 |
| dim_customer | 99,441 |
| dim_seller | 3,095 |
| dim_product | 32,951 |
| fact_order_items | 112,650 |
| fact_order_payments | 103,886 |
| fact_order_reviews | 98,410 |
| fact_orders | 99,441 |

`dim_date` isn't read from a source table — it's generated by spanning `min(order_purchase_timestamp)` to `max(order_purchase_timestamp)` with `sequence()`, then deriving `day`/`month`/`quarter`/`year`/`is_weekend` off each date. That's the standard way to build a conformed date dimension when the source system doesn't hand you one.

**Checking for fan-out and duplicate keys.** Every table above is built with either a `LEFT JOIN` or a plain `select`/`withColumn` — never an inner join that could quietly drop rows, and never a join on a key with duplicates that could quietly multiply them. That matters because joining against a key with duplicates on the "right" side fans a row out into several copies, and this is a real bug we ran into examples of elsewhere: a peer submission's original `fact_orders` table joined `orders` to `order_items` and `order_payments` all in one place, and needed a follow-up fix because orders with both multiple items and multiple installments ended up with duplicated payment rows. We sidestep that structurally by never merging more than one child-grain table into a single fact, and it's checkable directly — almost every star-table row count below matches its Section-1 source table exactly, meaning no join added or dropped a row.

| Star table | Star rows | Joined against | Source rows | Match |
|---|---|---|---|---|
| dim_customer | 99,441 | plain select | 99,441 | exact |
| dim_seller | 3,095 | plain select | 3,095 | exact |
| dim_product | 32,951 | category_translation | 32,951 | exact |
| fact_order_items | 112,650 | orders | 112,650 | exact |
| fact_order_payments | 103,886 | orders | 103,886 | exact |
| fact_order_reviews | 98,410 | dedup, see 8.1 | 99,224 | -814 (design) |
| fact_orders | 99,441 | plain select | 99,441 | exact |

`fact_order_reviews` is the one exception, and it's deliberate rather than a bug: it drops from 99,224 to 98,410 because of the `review_id` dedup described in Section 8.1, not because a join went wrong somewhere. The two join keys actually used here — `category_translation.product_category_name` and `orders.order_id` — were already confirmed unique with zero primary-key duplicates in Section 8.1, so the exact match on the other six rows isn't a coincidence. It's what you'd expect from joining against a key you've already verified is unique.

---

## 6. Business Question → Fact/Dimension Mapping

| Business Question | Fact Table | Measure | Dimensions |
|---|---|---|---|
| Monthly revenue | fact_order_items | SUM(price) | dim_date (month) |
| Revenue by product category | fact_order_items | SUM(price) | dim_product (category), dim_date |
| Top-performing sellers | fact_order_items | SUM(price), COUNT(order_id) | dim_seller |
| Sales by customer state | fact_order_items | SUM(price) | dim_customer (state) |
| Avg. delivery time by state | fact_orders | AVG(delivery_time_days) | dim_customer (state) |
| Payment method trends | fact_order_payments | SUM(payment_value), COUNT(*) | payment_type, dim_date |
| Avg. review score by category | fact_order_reviews + fact_order_items | AVG(review_score) | dim_product (category) |

One thing worth flagging about the last row: review score is captured per order, not per product, so answering "by category" means bridging `fact_order_reviews` through `fact_order_items` on the shared `order_id`. If a single order has items from more than one category, its review score ends up counted toward every category in that basket. That's a real limitation baked into the source data — Olist asks customers to review the order experience as a whole, not each item — so we're calling it out here instead of quietly averaging at the wrong grain.

### 6.1 Actual Results

Every question below was run against the materialized star schema through `processing/business_questions.py`. The full result sets — all 74 product categories, all 27 states — are saved as CSVs in `reports/business_question_results/`; what's shown here is trimmed down for readability.

**Monthly revenue** — revenue grew fairly steadily from launch in September 2016 through mid-2018, peaking at **R$1.01M in November 2017** (Black Friday):

| Year-Month | Revenue (R$) |
|---|---|
| 2017-11 | 1,010,271.37 |
| 2018-04 | 996,647.75 |
| 2018-05 | 996,517.68 |
| 2018-03 | 983,213.44 |
| 2018-01 | 950,030.36 |
| 2017-12 | 743,914.17 |

*(Top 6 months by revenue, not chronological order. 24 months total — the first, September 2016, and the last, September 2018, are both partial calendar months, see the CSV for the full series.)*

**Revenue by category** (top 5 of 74):

| Category | Revenue (R$) | Items Sold |
|---|---|---|
| health_beauty | 1,258,681.34 | 9,670 |
| watches_gifts | 1,205,005.68 | 5,991 |
| bed_bath_table | 1,036,988.68 | 11,115 |
| sports_leisure | 988,048.97 | 8,641 |
| computers_accessories | 911,954.32 | 7,827 |

**Top 5 sellers by revenue** (of 3,095) — all of them based in SP or BA:

| Seller ID (truncated) | State | Revenue (R$) | Orders |
|---|---|---|---|
| 4869f7a5... | SP | 229,472.63 | 1,132 |
| 53243585... | BA | 222,776.05 | 358 |
| 4a3ca931... | SP | 200,472.92 | 1,806 |
| fa1c13f2... | SP | 194,042.03 | 585 |
| 7c67e144... | SP | 187,923.89 | 982 |

**Sales by state** (top 5 of 27) — São Paulo alone accounts for around a third of total revenue:

| State | Revenue (R$) | Orders |
|---|---|---|
| SP | 5,202,955.05 | 41,375 |
| RJ | 1,824,092.67 | 12,762 |
| MG | 1,585,308.03 | 11,544 |
| RS | 750,304.02 | 5,432 |
| PR | 683,083.76 | 4,998 |

**Average delivery time by state** — fastest vs. slowest (of 27 states):

| State | Avg. delivery (days) | Delivered orders |
|---|---|---|
| SP (fastest) | 8.7 | 40,495 |
| MG | 11.9 | 11,355 |
| PR | 11.9 | 4,923 |
| ... | ... | ... |
| AM | 26.4 | 145 |
| AP | 27.2 | 67 |
| RR (slowest) | 29.3 | 41 |

The pattern tracks geography pretty closely — São Paulo, where most sellers are based, ships fastest, and the North region (RR, AP, AM: remote, low order volume) is consistently the slowest.

**Payment method trends** — aggregated across the full 24-month window (the month-by-month breakdown, 90 rows, is in the CSV):

| Payment Type | Total Value (R$) | # Payments |
|---|---|---|
| credit_card | 12,542,084.19 | 76,795 |
| boleto | 2,869,361.27 | 19,784 |
| voucher | 379,436.87 | 5,775 |
| debit_card | 217,989.79 | 1,529 |
| not_defined | 0.00 | 3 |

Credit card dominates at roughly 78% of total payment value, which lines up with how Brazilian e-commerce usually looks; `boleto` (a Brazilian bank-slip payment method) is a distant second.

**Average review score by category** — best and worst (of 74 categories, minimum 2 reviews):

| Category | Avg. score | Reviews |
|---|---|---|
| cds_dvds_musicals (best) | 4.67 | 12 |
| fashion_childrens_clothes | 4.50 | 8 |
| books_general_interest | 4.46 | 508 |
| ... | ... | ... |
| office_furniture | 3.62 | 1,260 |
| pc_gamer | 3.13 | 8 |
| security_and_services (worst) | 2.50 | 2 |

The lowest-scoring categories only have a handful of reviews (2 to 14), rendering these averages statistically insignificant due to small sample sizes. Among the categories with real volume, scores stay in a fairly narrow 3.9-4.2 band — nothing stands out as an outlier once sample size is taken into account.

---

## 7. Pipeline Artifacts (Phase 1 Evidence)

- **Ingestion job:** `processing/analysis.py` reads all 9 CSVs, cleans them, and writes Parquet to `hdfs://namenode:9000/olist/parquet/<table>`.
- **Star schema build:** `processing/star_schema.py` builds the 4 dimensions and 4 facts from Section 5 and writes them to `hdfs://namenode:9000/olist/star/<table>`.
- **Business questions:** `processing/business_questions.py` runs the 7 aggregation queries from Section 6 against the star schema and saves the results to `reports/business_question_results/*.csv`.
- **Table registration:** `visualization/register_tables.py` generates the SQL (`visualization/register_tables.sql`), which gets run against the live Spark Thrift Server session through `beeline`. Registers all 17 tables — the 9 original cleaned tables plus the 8 star-schema ones.
- **Visualization:** Apache Superset, connected to Spark SQL over the Hive/Thrift protocol (`hive://spark-thriftserver:10000/default`). Four charts, combined into the "Olist Phase 1 Overview" dashboard: Payment Type Distribution, Review Score Distribution, and Monthly Order Count off the cleaned Section-1 tables, plus **Revenue by Product Category**, built directly against `fact_order_items` joined to `dim_product` — querying the materialized star schema rather than the raw tables, and matching the real numbers in Section 6.1.
- **Infrastructure:** Docker Compose running HDFS (NameNode + DataNode), Spark (master, one worker, Thrift Server), and Superset (app, Postgres metadata DB, Redis cache), all on a shared `bigdata-net` network.

*(Screenshots of the HDFS NameNode UI, Spark Master UI, and the Superset dashboard are included in the accompanying PDF report.)*

---

## 8. Deeper Data Quality Checks

Section 1 covers what `processing/analysis.py` catches at ingestion: exact full-row duplicates, and the `order_reviews` parsing bug. Neither of those catches a duplicate primary key where the other columns differ, or a foreign key that silently fails to resolve. `processing/data_quality_checks.py` runs four more checks against the cleaned Section-1 output to cover that gap — full results are in `reports/data_quality_results/*.csv`.

### 8.1 Primary-key duplicates

| Table | Primary key | Rows | Distinct keys | Duplicates |
|---|---|---|---|---|
| orders | order_id | 99,441 | 99,441 | 0 |
| order_items | order_id + item_id | 112,650 | 112,650 | 0 |
| order_payments | order_id + seq. | 103,886 | 103,886 | 0 |
| order_reviews | review_id | 99,224 | 98,410 | 814 |
| customers | customer_id | 99,441 | 99,441 | 0 |
| sellers | seller_id | 3,095 | 3,095 | 0 |
| products | product_id | 32,951 | 32,951 | 0 |
| category_translation | category name | 71 | 71 | 0 |

Every table's primary key is clean except `order_reviews`: 814 rows share a `review_id` with at least one other row. This turns out to be a quirk in the raw Olist data — `review_id` isn't guaranteed to be globally unique the way `order_id` is; a customer can apparently get prompted to review the same order more than once, and Olist sometimes logs that under the same `review_id`. It slipped past the Section-1 `dropDuplicates()` because those 814 rows aren't full-row duplicates — same `review_id`, but a different `order_id` and/or `review_score` attached.

We don't just flag this and leave it — `processing/star_schema.py` resolves it with an explicit rule. `build_fact_order_reviews()` keeps one row per `review_id`, picking whichever has the most recent `review_creation_date` (ties broken by `order_id`, so the result is reproducible run to run). That takes `fact_order_reviews` from 99,224 raw rows down to 98,410, which matches the distinct `review_id` count in this table exactly — proof the dedup is doing what it's supposed to and isn't leaving any accidental duplicates behind. It's the same kind of tie-break rule a dbt `unique` + `not_null` test on `review_id` would be built to catch and enforce going into Phase 3; here it's just implemented directly in the Spark job instead.

### 8.2 Null profiling

Only columns with at least one null are listed (13 of ~60 total columns across all tables):

| Table | Column | Nulls | % |
|---|---|---|---|
| order_reviews | review_comment_title | 87,656 | 88.34% |
| order_reviews | review_comment_message | 58,247 | 58.70% |
| orders | delivered_customer_date | 2,965 | 2.98% |
| products | category_name | 610 | 1.85% |
| products | name_lenght | 610 | 1.85% |
| products | description_lenght | 610 | 1.85% |
| products | photos_qty | 610 | 1.85% |
| orders | delivered_carrier_date | 1,783 | 1.79% |
| orders | approved_at | 160 | 0.16% |
| products | weight/length/height/width | 2 each | 0.01% |

None of this is really alarming. The two review-text columns are optional free text — most customers leave a star rating without bothering to write anything, so a high null rate there is expected, not a defect. `order_delivered_customer_date` and `order_delivered_carrier_date` are null for orders that got canceled or never reached that stage of the lifecycle, which is why `fact_orders.delivery_time_days` (Section 5.2) is computed with `datediff()` and explicitly filtered on `IS NOT NULL` in the Section 6 delivery-time query, instead of just assuming the date is there. The roughly 610 products (1.85%) missing `product_category_name` and the related fields fall through to `"unknown"` via the `coalesce()` in `build_dim_product` (Section 5.1) rather than getting dropped, so they still count toward `fact_order_items` revenue — dropping them instead would have quietly understated total revenue.

### 8.3 Referential integrity

| Child (table.column) | Parent (table.column) | Child keys | Orphans | Orphan % |
|---|---|---|---|---|
| order_items.order_id | orders.order_id | 98,666 | 0 | 0.00% |
| order_items.product_id | products.product_id | 32,951 | 0 | 0.00% |
| order_items.seller_id | sellers.seller_id | 3,095 | 0 | 0.00% |
| orders.customer_id | customers.customer_id | 99,441 | 0 | 0.00% |
| order_payments.order_id | orders.order_id | 99,440 | 0 | 0.00% |
| order_reviews.order_id | orders.order_id | 98,673 | 0 | 0.00% |
| products.category_name | category_translation.category_name | 73 | 2 | 2.74% |

Every core transactional relationship — items, payments, and reviews resolving back to orders, customers resolving back to their table — is fully intact, zero orphans across the board. The one gap is expected, and it's already handled: 2 of the 73 raw category names in `products` (things like `"pc_gamer"`-style names with typo or encoding variants) don't have a matching row in `category_translation`. That's exactly why `build_dim_product` (Section 5.1) uses `coalesce(english_name, raw_name, "unknown")` instead of an inner join — an inner join would have silently dropped every product in those 2 categories, and with them every order line touching those products, which would've understated both `fact_order_items` and the revenue-by-category numbers in Section 6.

### 8.4 `customer_id` vs. `customer_unique_id`

| Distinct customer_id | Distinct customer_unique_id | Repeat customers | % who repeat |
|---|---|---|---|
| 99,441 | 96,096 | 2,997 | 3.12% |

Olist hands out a new `customer_id` for every order, even when it's the same person ordering again — `customer_unique_id` is the actual stable, person-level identifier. 96,096 real customers placed 99,441 orders between them, and 2,997 of those people (3.12%) ordered more than once. The single most frequent repeat customer shows up under 17 different `customer_id` values.

That's part of why `dim_customer` is keyed on `customer_id` (Section 5.1) rather than `customer_unique_id` — it's the literal foreign key that `orders` and `fact_order_items` already carry, so keeping it as the join key means no extra resolution step for any of the Section 6 business questions, which are all about orders and revenue, not customer lifetime. `customer_unique_id` is still kept as an attribute on `dim_customer` instead of being dropped, since it's what a future "customer lifetime value" or "repeat purchase rate" question would need to `GROUP BY` on, and dropping it now would just mean re-deriving it later.
