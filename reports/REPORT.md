# Phase 1 Report — Ingest & Visualize

**Pipeline:** Olist CSVs → Apache Spark → Parquet on HDFS → Spark ThriftServer → Apache Superset

All Phase 1 requirements are implemented and verified end-to-end:

1. The 9 Olist CSV tables are downloaded from Kaggle (`scripts/download_dataset.py`).
2. Apache Spark reads the CSVs and writes them to **HDFS in Parquet format** (`processing/analysis.py`).
3. The Parquet directories are registered as SQL tables on the **Spark ThriftServer** (`visualization/register_tables.py`).
4. **Apache Superset** connects to the ThriftServer over `hive://` and serves a five-chart dashboard (`visualization/setup_superset.py`).

---

## Architecture

```
[Kaggle: Olist dataset — 9 CSV tables, ~120 MB]
        |  scripts/download_dataset.py  ->  data/raw/
        v
[Apache Spark 3.3 cluster]  (master + 1 worker, docker)
        |  processing/analysis.py  (spark-submit)
        |  · header + schema inference
        |  · multiLine/quote/escape handling for free-text review comments
        v
[HDFS]  hdfs://namenode:9000/olist/<table>/   (Parquet, ~54 MB total)
        |
        |  visualization/register_tables.py  (PyHive -> ThriftServer)
        |  CREATE TABLE <t> USING PARQUET LOCATION 'hdfs://...'
        v
[Spark ThriftServer]  (HiveServer2 protocol, port 10000)
        |
        |  hive://hive@spark-thriftserver:10000/default
        v
[Apache Superset 4.0]  ->  "Olist E-Commerce Overview" dashboard
```

## Ingest results

`processing/analysis.py` ran on the Spark cluster (`spark://spark-master:7077`) and
completed in **56 s**. Row counts verified after re-reading each Parquet directory
from HDFS:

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

Notes:

- Columnar storage + Snappy compression shrinks the data from ~120 MB CSV to ~54 MB Parquet.
- `olist_order_reviews_dataset.csv` contains quoted, multi-line free-text comments;
  it must be read with `multiLine=true` and `quote`/`escape` set to `"` — otherwise the
  row count is wrong. The correct count (99,224) confirms the parse.
- Timestamps are inferred as real `TIMESTAMP` columns, which is what makes the
  time-series chart in Superset work without extra casting.

## Table registration

The ThriftServer keeps its metastore inside the container, so
`visualization/register_tables.py` (PyHive) simply drops and re-creates the 9 tables as
external Parquet tables pointing at HDFS. It is idempotent — re-run it any time the
ThriftServer container is recreated.

## Superset dashboard

`visualization/setup_superset.py` configures Superset through its REST API, so the whole
visualization layer is reproducible: it creates the database connection, 9 physical
datasets, 2 virtual (joined) datasets, 5 charts, and the dashboard, and it is safe to
re-run (idempotent).

![Olist E-Commerce Overview dashboard](img/dashboard.png)

### Findings

- **Monthly Orders** — steady growth from launch (Oct 2016) through 2018, peaking at
  ~7.5 k orders in November 2017 (Black Friday). The cliff at Sep 2018 is the end of
  the dataset, not a business event.
- **Revenue by Customer State** — São Paulo (SP) dominates with ~R$ 5.2 M in item
  revenue, more than the next three states combined — consistent with SP's economic
  weight.
- **Top Categories** — `health_beauty` (~R$ 1.26 M) and `watches_gifts` lead revenue,
  followed by `bed_bath_table` and `sports_leisure`.
- **Payment Methods** — credit card is 78.4 % of payment value, `boleto` 17.9 %;
  vouchers and debit cards are marginal.
- **Review Scores** — strongly bimodal: ~57 k five-star reviews vs ~11 k one-star,
  the classic "love it or hate it" e-commerce pattern.

## How to run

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

### Other fixes to the starter code

- Added `docker/requirements.txt` — `Dockerfile.dev` COPYs it, but it was missing from
  the repo, so the dev image could not build. PySpark is pinned to 3.3.0 to match the
  cluster images.
