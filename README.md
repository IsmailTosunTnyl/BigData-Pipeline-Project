# Big Data Analytics Pipeline — Olist E-Commerce

A hands-on big data project built around the
[Olist Brazilian E-Commerce public dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) —
~100,000 real orders from Brazil's largest online marketplace (2016–2018).

The project is developed in stages. Each stage adds a new layer to the pipeline. More stages will be added over time.

---

## 📌 Important Notes

### Submission
Each student must **fork or clone this repository**, implement their solution, and submit by **opening a Pull Request (PR) back to this repository** with their completed work. PRs are the only accepted submission method.

### Docker is Optional
The Docker Compose files and scripts provided in this repo are **starter code only** — a reference setup to help you get up and running quickly. You are **not required** to use Docker. Feel free to run HDFS, Spark, and Superset however you prefer (local install, cloud, a different container setup, etc.), as long as the pipeline works end-to-end.

---

## Architecture (Phase 1)

```
[Olist Dataset — 9 CSV Tables]
        |
        v
[Apache Spark]
  · Reads CSVs
  · Writes Parquet
        |
        v
[HDFS or MinIO]
        |
        v
[Apache Superset — Simple Charts]
```

---


## Phases

### ✅ Phase 1 — Ingest & Visualize

> **Current task**

- Download the Olist dataset (9 CSV tables).
- Import all CSVs into **HDFS or MinIO** in **Parquet format** using Apache Spark.
- Connect Apache Superset to the stored data and create a few simple charts/diagrams.

No advanced transformations are required for this phase.

---

### ✅ Phase 2 — Building Data Pipeline
From a business perspective, the driving incentive for creating data pipelines is to design a system to transform their most valuable asset –raw data –into actionable information

<img width="737" height="883" alt="image" src="https://github.com/user-attachments/assets/6b6e5f56-0825-49bf-b53f-2007ad6d423b" />


| File | Rows | Description |
|---|---|---|
| olist_orders_dataset.csv | ~100k | Order lifecycle: timestamps, status |
| olist_order_items_dataset.csv | ~112k | Items: product, seller, price, freight |
| olist_order_payments_dataset.csv | ~104k | Payment type, installments, value |
| olist_order_reviews_dataset.csv | ~100k | Review score (1–5) and comment |
| olist_customers_dataset.csv | ~100k | Customer city, state, zip code |
| olist_sellers_dataset.csv | ~3k | Seller city, state, zip code |
| olist_products_dataset.csv | ~33k | Category, dimensions, weight |
| olist_geolocation_dataset.csv | ~1M | ZIP code → lat/lng |
| product_category_name_translation.csv | ~71 | Portuguese → English category names |


STUDY:
- Is data clean? Explain what clean data means? any duplicate entities in it? if so de-duplicate.
- Based on given input data above, what should our output look like to reply the business questions below? Reason about it.
- ETL or ELT approach you adopted to transform the data, why? Learn more about dbt and explain.
- Explain the layers and / or the logic in your architecture.
- Create star schema(s), explain fact & dimension tables and how they can respond the questions
- Python / sql or both you can use, up to you:



| Business Question | Fact Table | Dimensions |
|---|---|---|
| Monthly revenue | | |
| Revenue by product category | | |
| Top-performing sellers | | |
| Sales by customer state | | |
| Average delivery time by state | | |
| Payment method trends | | |
| Average review score by category | | |

---

### ✅ Phase 3 — Re-Construct The Data Pipeline
**Phase 3 will focus on two main objectives:**
1. Integrate Apache Airflow as an orchestrator to automate, schedule, and monitor data pipeline jobs:
2. Implement dbt (Data Build Tool) to handle data transformations and establish a Medallion Architecture.

<img width="1060" height="418" alt="image" src="https://github.com/user-attachments/assets/ad57ffb8-bd0e-42b9-93e1-32e949547abd" />

**STUDY:**
1. Explain Apache Airflow core components with 1 sentence
2. Automate data ingestion and dbt (star schema) transformations with Airflow:
- Build your DAG,
- Provide a walk-through explaining your architectural decisions.
- Define explicit boundaries, operator choices, and resource configurations for each task within the workflow.
4. Migrate and re-build your existing star schema into a dbt (Data Build Tool) project.
- You will restructure the data pipeline into a multi-layered Medallion Architecture (Bronze, Silver, Gold) to enforce clean data boundaries, improve data quality, and modularize your transformations.
- Depict it in a diagram or visualize it as you wish. Explore the benefits of the architecture.
5. Explain the challenging parts of this reconstruction.







---

## Docker Quick Start (Optional)

The following commands use the provided Docker Compose files as a starting point.

**1. Create the shared network**

```bash
# Linux / macOS
bash scripts/setup_network.sh

# Windows (PowerShell)
.\scripts\setup_network.ps1
```

**2. Start the services**

```bash
docker compose -f docker/docker-compose-hdfs.yml up -d
docker compose -f docker/docker-compose-spark.yml up -d
docker compose -f docker/docker-compose-superset.yml up -d
```

| Service         | URL                       | Credentials   |
|-----------------|---------------------------|---------------|
| HDFS NameNode   | http://localhost:9870     |               |
| Spark Master    | http://localhost:8080     |               |
| Superset        | http://localhost:8088     | admin / admin |

**3. Stop everything**

```bash
docker compose -f docker/docker-compose-superset.yml down
docker compose -f docker/docker-compose-spark.yml down
docker compose -f docker/docker-compose-hdfs.yml down
```

---

## Running This Implementation (Phase 1 & 2)

This is the exact command sequence used to produce the results in `reports/REPORT.md` / `reports/Phase2_Report.pdf`, from a clean checkout.

**1. Start every service, including the dev container**

The dev container (`docker-compose-dev.yml`) is what actually runs the Python/PySpark scripts below — it's not started by the Quick Start commands above, so don't skip it:

```bash
bash scripts/setup_network.sh   # or scripts/setup_network.ps1 on Windows

docker compose -f docker/docker-compose-hdfs.yml up -d
docker compose -f docker/docker-compose-spark.yml up -d
docker compose -f docker/docker-compose-dev.yml up -d
docker compose -f docker/docker-compose-superset.yml up -d   # optional, only needed for visualization
```

Verify everything is up: `docker ps` should show `namenode`, `datanode`, `spark-master`, `spark-worker-1`, `spark-thriftserver`, `olist-dev` (and the 3 Superset containers if you started that stack) all in `Up`/`healthy` status. On a machine restart, these containers do not restart automatically — re-run the `up -d` commands above.

**2. Get Kaggle credentials and download the dataset**

Create an API token at [kaggle.com/settings](https://www.kaggle.com/settings) → "Create New Token", then either drop the downloaded file at `~/.kaggle/kaggle.json` (legacy format) or `~/.kaggle/access_token` (new token format), or export it as `KAGGLE_API_TOKEN`. Then:

```bash
docker exec -it olist-dev python scripts/download_dataset.py
```

This downloads the 9 Olist CSVs into `data/raw/`.

**3. Ingest raw CSVs into HDFS as clean Parquet**

```bash
docker exec -it olist-dev python processing/analysis.py
```

Reads all 9 CSVs, removes duplicate rows, fixes the `order_reviews` multiline-parsing bug (see REPORT.md Section 1), and writes Parquet to `hdfs://namenode:9000/olist/parquet/<table>`.

**4. Build the star schema**

```bash
docker exec -it olist-dev python processing/star_schema.py
```

Builds `dim_date`, `dim_customer`, `dim_seller`, `dim_product`, `fact_order_items`, `fact_order_payments`, `fact_order_reviews`, `fact_orders` (design in REPORT.md Section 5) from the cleaned Parquet tables and writes them to `hdfs://namenode:9000/olist/star/<table>`.

**5. Run the deeper data-quality checks**

```bash
docker exec -it olist-dev python processing/data_quality_checks.py
```

PK-level duplicate check, null profiling, referential integrity (FK orphan) check, and a `customer_id` vs `customer_unique_id` breakdown — beyond the full-row dedup already done in step 3. Results are printed and saved to `reports/data_quality_results/*.csv`. See REPORT.md Section 8.

**6. Compute the business question results**

```bash
docker exec -it olist-dev python processing/business_questions.py
```

Runs the 7 business-question aggregations (REPORT.md Section 6) against the star schema and saves results to `reports/business_question_results/*.csv`.

**7. Register tables for Superset (SQL serving layer)**

The Spark Thrift Server keeps its table catalog in memory, so tables have to be (re-)registered against the *live* session via `beeline`, not through a separate `spark-submit` job:

```bash
docker exec -it olist-dev python visualization/register_tables.py
docker exec -it spark-thriftserver /spark/bin/beeline -u jdbc:hive2://localhost:10000 -f /app/visualization/register_tables.sql
```

Re-run this any time a table's underlying Parquet schema changes (e.g. after re-running step 3 with different cleaning logic) — otherwise Superset/beeline will throw a stale-schema error.

**8. Connect Superset**

Open http://localhost:8088 (admin/admin) → Settings → Database Connections → connect via the Hive/Thrift protocol at `hive://spark-thriftserver:10000/default` → build charts through SQL Lab ("Create Chart" from a query, not the dataset-picker dropdown, which does not reliably list Spark SQL tables in this setup).
