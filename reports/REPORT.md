# Big Data Analytics Pipeline — Phase 1 Report

**Phase 1 — Ingest & Visualize · Olist Brazilian E-Commerce Dataset**

> 📄 This report is also available as a PDF: [`Phase1_Report.pdf`](Phase1_Report.pdf)

## 1 · Executive summary

This report documents the Phase 1 implementation of the course big-data pipeline. The
task: take the Olist Brazilian e-commerce dataset (9 CSV tables, ~100,000 real orders
from 2016–2018), load it into a distributed storage system in a columnar format using
Apache Spark, and build interactive visualizations on top of it with Apache Superset.

The pipeline was built with Docker on a single machine and verified **end-to-end**:
every chart on the final dashboard is computed live by Spark from Parquet files stored
in HDFS. The full ingest of 1.55 million rows across 9 tables completed in 56 seconds,
and columnar compression reduced the data footprint by 55 % (120 MB → 54 MB).

## 2 · Technology choices and why

| Component | Role in the pipeline | Why this choice |
|-----------|----------------------|-----------------|
| **Apache Spark 3.3** | Reads the raw CSVs, converts them to Parquet | Distributed engine that scales the same code from 120 MB to terabytes; handles schema inference and malformed multi-line CSV records. |
| **Parquet** | Storage format for every table | Columnar + compressed: 55 % smaller than CSV, preserves real types (timestamps, doubles), and analytic queries read only the columns they need. |
| **HDFS** | Distributed file system holding the Parquet data | The canonical Hadoop storage layer; replication and block placement come for free, and Spark reads/writes it natively (chosen over MinIO because the starter cluster is already wired for `hdfs://`). |
| **Spark ThriftServer** | SQL gateway (HiveServer2 protocol) over the data | Lets any BI tool query Spark with plain SQL over `hive://` — no data copies into a separate warehouse. |
| **Apache Superset 4.0** | BI layer: datasets, charts, dashboard | Open-source, connects to the ThriftServer via PyHive, and its REST API lets the whole dashboard be created reproducibly from code. |

## 3 · Architecture

All services run as Docker containers on one shared network (`bigdata-net`). The
repository is mounted into the Spark containers, so jobs are submitted against the real
cluster (master + worker) rather than local mode. Annotations on the right name the
script that implements each hop:

![Pipeline architecture](img/arch.png)

*Figure 1 — Pipeline architecture. Every hop is implemented by a script in the repository.*

## 4 · What was done, step by step

### 4.1 · Dataset acquisition

The 9 Olist tables (~120 MB of CSV) were downloaded from Kaggle into `data/raw/`. The
data is kept out of git (`.gitignore`) — anyone reproducing the project pulls it with
`scripts/download_dataset.py` and a Kaggle API token.

### 4.2 · Infrastructure

Three compose stacks were started: HDFS (NameNode + DataNode), Spark (master, one
worker, ThriftServer) and Superset (web app + PostgreSQL metadata DB + Redis). Two
starter-code problems had to be fixed along the way:

- **Port collisions.** The development machine already used ports 8080, 8088, 9000 and
  10000, so the *host-side* mappings were shifted (Superset → 18088, Spark UI → 18080,
  ThriftServer → 11000, HDFS API → 19000). Container-to-container wiring is untouched,
  so the change is purely local convenience.
- **Missing file.** `Dockerfile.dev` copies a `requirements.txt` that did not exist in
  the repo, so the dev image could not build. The file was added with PySpark pinned to
  3.3.0 to match the cluster images.

### 4.3 · Ingest — CSV to Parquet on HDFS

`processing/analysis.py` is a PySpark job submitted to the cluster
(`spark://spark-master:7077`). For each table it reads the CSV with header and schema
inference, then writes Parquet to `hdfs://namenode:9000/olist/<table>/`. Two details
matter:

- **Multi-line reviews.** The reviews CSV embeds quoted, multi-line free-text comments.
  Read naively, rows split apart and the counts are wrong. The job sets
  `multiLine=true` with explicit quote/escape characters; the resulting 99,224 rows
  match the dataset's documented size, confirming a correct parse.
- **Verification built in.** After each write the job re-reads the Parquet from HDFS
  and counts rows — what lands in storage is what gets validated, not what was in
  memory.

### 4.4 · SQL layer — registering the tables

Superset cannot read Parquet files directly; it speaks SQL.
`visualization/register_tables.py` connects to the Spark ThriftServer with PyHive and
issues `CREATE TABLE … USING PARQUET LOCATION 'hdfs://…'` for each of the 9 tables. The
script is idempotent (drop-and-recreate) because the ThriftServer's metastore lives
inside the container and is lost when it is recreated — re-running the script restores
the SQL layer in seconds.

### 4.5 · Visualization — Superset as code

Rather than clicking the dashboard together in the UI,
`visualization/setup_superset.py` drives Superset's REST API: it creates the `hive://`
database connection, 9 physical datasets, 2 virtual datasets (SQL joins for
revenue-by-state and category-revenue), 5 charts and the dashboard layout. The script
is idempotent, so the entire BI layer is version-controlled and reproducible — the same
reasoning as infrastructure-as-code.

## 5 · Ingest results

| Table                          | Rows      | Columns | Parquet size |
|--------------------------------|-----------|---------|--------------|
| customers                      | 99,441    | 5       | 6.6 MB       |
| geolocation                    | 1,000,163 | 5       | 16.3 MB      |
| order_items                    | 112,650   | 7       | 6.5 MB       |
| order_payments                 | 103,886   | 5       | 3.7 MB       |
| order_reviews                  | 99,224    | 7       | 9.2 MB       |
| orders                         | 99,441    | 8       | 10.1 MB      |
| products                       | 32,951    | 9       | 1.3 MB       |
| sellers                        | 3,095     | 4       | 124 KB       |
| product_category_translation   | 71        | 2       | 3 KB         |
| **Total**                      | **1,550,922** |     | **~54 MB**   |

![CSV vs Parquet sizes](img/sizes.png)

*Figure 2 — Raw CSV vs. Parquet-on-HDFS size per table. Columnar storage plus Snappy
compression halves the footprint while keeping real column types.*

Timestamps are inferred as real `TIMESTAMP` columns, which is what makes the
time-series chart in Superset work without extra casting.

## 6 · The dashboard and what it shows

The "Olist E-Commerce Overview" dashboard contains five charts, each computed live by
Spark from the Parquet tables at view time (no extracts or caching tricks):

![Olist E-Commerce Overview dashboard](img/dashboard.png)

*Figure 3 — Superset dashboard, rendered from live ThriftServer queries.*

### Findings

- **Growth story:** orders grow steadily from launch (Oct 2016) and peak at
  ~7,500/month in November 2017 — Black Friday. The cliff at Sep 2018 is simply the end
  of the dataset.
- **Geography:** São Paulo alone generates ~R$ 5.2 M of item revenue, more than the
  next three states combined.
- **Categories:** health & beauty (~R$ 1.26 M) and watches & gifts lead; the top-10
  chart uses a SQL join to translate Portuguese category names.
- **Payments:** credit cards carry 78.4 % of payment value; boleto — a Brazil-specific
  cash voucher — is a substantial 17.9 %.
- **Reviews:** strongly bimodal — ~57 k five-star vs ~11 k one-star reviews, the
  classic "love it or hate it" e-commerce pattern.

## 7 · How the result was verified

- Row counts checked three times: after the Spark write (re-read from HDFS), over SQL
  through the ThriftServer, and implicitly by the dashboard charts.
- HDFS contents inspected with `hdfs dfs -du` — all 9 Parquet directories present with
  plausible sizes.
- The dashboard was opened in a real browser session and all five charts rendered with
  live data (Figure 3 is that screenshot).

## 8 · Reproducing the pipeline

```bash
# 0. One-time: shared docker network
bash scripts/setup_network.sh

# 1. Dataset (needs ~/.kaggle/kaggle.json)
python scripts/download_dataset.py                     # -> data/raw/*.csv

# 2. Infrastructure
docker compose -f docker/docker-compose-hdfs.yml up -d
docker compose -f docker/docker-compose-spark.yml up -d
docker compose -f docker/docker-compose-superset.yml up -d --build

# 3. Ingest: CSV -> Parquet on HDFS (runs on the Spark cluster)
docker exec spark-master /spark/bin/spark-submit \
    --master spark://spark-master:7077 /app/processing/analysis.py

# 4. Register the Parquet tables on the ThriftServer
pip install 'pyhive[hive_pure_sasl]' requests
THRIFT_PORT=11000 python visualization/register_tables.py

# 5. Create the Superset database/datasets/charts/dashboard
python visualization/setup_superset.py
```

Then open the dashboard at http://localhost:18088 (login `admin` / `admin`).

### Port mappings (changed from the starter code)

The default host ports were already occupied on the development machine, so the
compose files publish these services on shifted host ports. **Container-to-container
communication is unchanged** — only the host side moved:

| Service            | Container port | Host port (this repo) |
|--------------------|----------------|-----------------------|
| HDFS NameNode UI   | 9870           | 9870                  |
| HDFS API           | 9000           | 19000                 |
| Spark Master UI    | 8080           | 18080                 |
| Spark ThriftServer | 10000          | 11000                 |
| Superset UI        | 8088           | 18088                 |

If the defaults are free on your machine you can map them back 1:1; nothing else
depends on the host ports (`register_tables.py` and `setup_superset.py` accept
`THRIFT_PORT` / `SUPERSET_URL` env overrides).

## 9 · Status and next steps

- All Phase 1 requirements are implemented, verified, and committed.
- Phase 2 will build on this foundation — the ThriftServer SQL layer and the scripted
  Superset setup are designed to absorb new transformations without rework.
