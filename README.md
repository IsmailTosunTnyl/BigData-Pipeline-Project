# Big Data Analytics Pipeline — Olist E-Commerce

[![CI](https://github.com/Vedat-ayaz/BigData-Pipeline-Project/actions/workflows/ci.yml/badge.svg)](https://github.com/Vedat-ayaz/BigData-Pipeline-Project/actions/workflows/ci.yml)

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
| Monthly revenue | `fact_order_items` | `dim_date` |
| Revenue by product category | `fact_order_items` | `dim_product` |
| Top-performing sellers | `fact_order_items` | `dim_seller` |
| Sales by customer state | `fact_order_items` | `dim_customer` |
| Average delivery time by state | `fact_orders` | `dim_customer` |
| Payment method trends | `fact_payments` | `dim_date` |
| Average review score by category | `fact_reviews` (+ `fact_order_items` bridge) | `dim_product` |

(One-page summary PDF — all STUDY answers + architectural notes:
[`reports/REPORT_1page.pdf`](reports/REPORT_1page.pdf). Full write-up with
reasoning: [`reports/REPORT.md`](reports/REPORT.md).)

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

## Autonomous Pipeline + Visualization UI (extension)

Beyond the base assignment, this fork adds an autonomous layer:

- **`pipeline/run_pipeline.py`** — orchestrator: detects raw data changes via a
  manifest, ingests with **Spark** (falls back to DuckDB if no Java 17), then
  builds **silver** (cleaning/de-dup) and **gold** (star schema) layers.
  Run once: `python -m pipeline.run_pipeline` · daemon: `--watch 30`
- **`app/app.py`** — Streamlit UI: pick any table from any layer and charts are
  generated automatically from inferred column types (time series, bars,
  histograms, geo map). Includes ready-made dashboards for the 7 business
  questions and a one-click / auto pipeline trigger.

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python scripts/download_dataset.py
.venv/bin/python -m pipeline.run_pipeline
.venv/bin/streamlit run app/app.py     # http://localhost:8501
```

Data layout: `data/raw` (CSV) → `data/lake/bronze` → `silver` → `gold` (Parquet).

### Real-time simulation (Kafka + Spark Structured Streaming)

Historical orders are replayed into Kafka as if they were happening now, and a
Spark Structured Streaming job maintains live windowed aggregates:

```bash
docker compose -f docker/docker-compose-kafka.yml up -d   # single-node KRaft broker
# then use the "🔴 Canlı Akış" tab in the UI (one-click start/stop), or manually:
python streaming/producer.py --eps 25                     # replay events to Kafka
JAVA_HOME=/opt/homebrew/opt/openjdk@17 python streaming/stream_job.py
```

Live snapshots land in `data/lake/streaming/` (`timeline`, `by_state`,
`by_category`) and the UI auto-refreshes every 3 seconds.

### Natural-language querying (local LLM)

The "🤖 Akıllı Sorgu" tab turns a plain-language question into a read-only
DuckDB SQL query over the star schema, runs it, and picks a chart — powered by
a fully local model via [Ollama](https://ollama.com) (default: `qwen2.5-coder:3b`,
structured JSON output). No API key, no data leaves the machine.

```bash
brew install ollama            # if not installed
ollama pull qwen2.5-coder:3b   # ~2 GB
# override with e.g. OLLAMA_MODEL=llama3.1 if you have more RAM
```

Guardrails allow a single `SELECT`/`WITH` statement only (DDL/DML is rejected).

Two local models split the work: `qwen2.5-coder:3b` writes the SQL, `qwen2.5:3b`
writes the Turkish commentary (override with `OLLAMA_MODEL` / `OLLAMA_INSIGHT_MODEL`).

### Query-to-insight & automatic reporting

- After every smart query, the result table is fed back to the local LLM which
  returns a 2-3 sentence insight shown above the chart.
- The **"📝 Raporu oluştur"** button (İş Soruları tab) runs all seven business
  questions and produces a self-contained interactive HTML report plus a
  Markdown version (`reports/auto_report.html`, `reports/REPORT_auto.md`),
  each section annotated by the local LLM. CLI: `python app/report_gen.py [--no-llm]`.

---

## Phase 3 Implementation Details

Implemented as: **dbt** (star schema rebuild, medallion architecture) +
**Apache Airflow** (orchestration) + **MinIO** (object storage) +
**Superset** (connected to the dbt-built warehouse). Written STUDY answers,
architectural decisions, and challenges are in
[`reports/REPORT.md`](reports/REPORT.md).

### dbt — star schema rebuilt as a dbt-duckdb project

`dbt-core` doesn't yet support Python 3.14 (the main venv), so it lives in
its own venv:

```bash
python3.11 -m venv .venv-dbt
.venv-dbt/bin/pip install dbt-core dbt-duckdb

cd dbt_olist
../.venv-dbt/bin/dbt run  --profiles-dir .   # 25 models: 9 staging + 9 marts + 7 business
../.venv-dbt/bin/dbt test --profiles-dir .   # 37 tests (unique/not_null/relationships)
../.venv-dbt/bin/dbt docs generate --profiles-dir .   # lineage graph -> target/index.html
```

Sources read Spark's bronze Parquet directly (`models/staging/sources.yml`,
external `read_parquet` locations); staging = silver (de-dup/cleaning),
marts = gold (star schema), `marts/business` = the 7 business questions.
Output lands in `data/lake/warehouse.duckdb`.

### Apache Airflow — DAG orchestration

Also its own venv (avoids dependency clashes with dbt/Spark):

```bash
python3.11 -m venv .venv-airflow
AIRFLOW_VERSION=2.10.4; PYVER=3.11
.venv-airflow/bin/pip install "apache-airflow==${AIRFLOW_VERSION}" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYVER}.txt"

export AIRFLOW_HOME=$(pwd)/airflow
.venv-airflow/bin/airflow db migrate
.venv-airflow/bin/airflow dags test olist_pipeline 2026-01-01   # run the whole DAG once, no scheduler needed
```

DAG (`airflow/dags/olist_pipeline_dag.py`): `ingest_bronze` (Spark, `BashOperator`)
→ `dbt_run` → `dbt_test` → `refresh_dashboards` (`PythonOperator`, writes
`reports/last_pipeline_run.json` + best-effort Superset health check).
Operator choices, resource limits, and task boundaries are documented in the
DAG's module docstring and in `reports/REPORT.md`.

### MinIO — real object-storage write

Lighter than the HDFS NameNode+DataNode pair for an 8 GB dev machine, and an
equally valid option per the assignment ("HDFS or MinIO"):

```bash
bash scripts/setup_network.sh   # creates the shared bigdata-net network (once)
docker compose -f docker/docker-compose-minio.yml up -d
JAVA_HOME=/opt/homebrew/opt/openjdk@17 .venv/bin/python processing/analysis.py \
  --target s3a://olist-data/bronze
```

Verified: 9 tables / 18 objects / 54 MB written via Spark's `hadoop-aws:3.4.2`
(must match the Hadoop client version bundled with the installed PySpark).
Console: http://localhost:9001 (minioadmin/minioadmin).

### Superset — connected to the dbt warehouse

```bash
docker compose -f docker/docker-compose-superset.yml up -d --build
.venv/bin/python scripts/setup_superset.py   # provisions DB connection + 5 charts + dashboard via REST API
```

Connects via `duckdb-engine` directly to `data/lake/warehouse.duckdb`
(mounted into the container) — no Spark ThriftServer/Hive needed.
Dashboard: http://localhost:8088 (admin/admin).

---

## Delivery-Delay Prediction — FastAPI Microservice

The delivery-delay model (`pipeline/delivery_model.py`, same one used in the
Streamlit tab) is also served as an independent, containerized REST API —
not just embedded in a notebook-style UI:

```bash
# Local (no Docker):
.venv/bin/uvicorn api.main:app --reload --port 8000

# Containerized:
docker compose -f docker/docker-compose-api.yml up -d --build
```

Swagger UI: http://localhost:8000/docs · Health check: `GET /health`

```bash
curl -X POST http://localhost:8000/predict -H "Content-Type: application/json" -d '{
  "customer_state": "RR", "seller_state": "SP", "category_en": "bed_bath_table",
  "n_items": 1, "total_price": 120.0, "total_freight": 20.0,
  "avg_weight_g": 500.0, "estimated_days": 15, "month": 6, "day_of_week": 2
}'
# {"late_probability":0.9689,"risk_level":"Yüksek","model_version":"..."}
```

Pydantic request/response schemas (`api/schemas.py`) give automatic input
validation (422 with a clear message for out-of-range values or unknown
states) and OpenAPI docs for free. The container has a Docker `HEALTHCHECK`
hitting `/health`, and mounts `data/lake` read/write so it trains the model
once and reuses the same `.joblib` file the Streamlit app uses.

---

## Testing & CI

Every push/PR runs two independent GitHub Actions jobs
(`.github/workflows/ci.yml`):

- **`pytest` (`tests/`)** — unit tests for the silver/gold SQL transformations
  in `pipeline/transform.py` and the delivery-delay model's sklearn pipeline,
  all against small in-memory synthetic tables (no Kaggle download needed).
  Run locally: `.venv/bin/python -m pytest tests/ -v`
- **`dbt run` + `dbt test`** — the real 25-model/37-test dbt project, run
  against tiny synthetic bronze fixtures generated by
  `scripts/generate_ci_fixtures.py` (consistent fake orders/customers/products
  with valid foreign keys), so the actual `sources.yml` → `read_parquet` path
  is exercised end-to-end, not mocked out.
