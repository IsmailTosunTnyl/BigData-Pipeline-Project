"""
olist_medallion — the end-to-end pipeline DAG (Phase 3).

    ingest_bronze  ->  load_raw  ->  dbt_build  ->  refresh_superset

Task boundaries follow the medallion layers, so each task has exactly one
responsibility, one failure domain, and one system it talks to:

  ingest_bronze    DockerOperator. Launches a one-shot Spark container that
                   submits the CSV->Parquet job to the Spark cluster and
                   lands bronze in MinIO. Docker gives the task an explicit
                   resource envelope (2g memory limit here, plus
                   spark.cores.max=2 / 1g executors inside the cluster) and
                   keeps Spark's runtime out of the Airflow image.

  load_raw         PythonOperator. Copies bronze Parquet 1:1 into the
                   warehouse `raw` schema (the "L" of ELT). Pure I/O at MB
                   scale — a Python task in-process is cheaper and simpler
                   than spinning up Spark for it.

  dbt_build        BashOperator. Runs `dbt build`, which materializes silver
                   + gold *and* executes every schema test in dependency
                   order — data quality failures stop the pipeline here,
                   before anything reaches the BI layer.

  refresh_superset PythonOperator. Pokes the Superset API so the gold
                   datasets pick up fresh column metadata; a thin, idempotent
                   HTTP call.

Idempotency: every stage overwrites its layer (bronze overwrite, raw
drop/create, dbt full-refresh materializations), so re-running the DAG — or
any single task — converges to the same state. schedule is daily but manual
triggering is the expected mode for the course project.
"""

import os
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

REPO = "/opt/airflow/repo"
HOST_REPO_DIR = os.environ["HOST_REPO_DIR"]

S3A_JARS = ",".join([
    "/app/docker/jars/hadoop-aws-3.3.2.jar",
    "/app/docker/jars/aws-java-sdk-bundle-1.11.1026.jar",
])

SPARK_SUBMIT = (
    "/spark/bin/spark-submit "
    "--master spark://spark-master:7077 "
    "--conf spark.cores.max=2 "
    "--conf spark.executor.memory=1g "
    f"--jars {S3A_JARS} "
    "/app/ingestion/ingest_bronze.py"
)


def load_raw_callable():
    """Import the loader from the mounted repo and run it."""
    sys.path.insert(0, REPO)
    from warehouse.load_bronze_to_raw import main
    main()


def refresh_superset_callable():
    """Refresh the gold datasets so Superset re-syncs column metadata."""
    import json

    import requests

    base = os.environ.get("SUPERSET_URL", "http://superset:8088")
    user = os.environ.get("SUPERSET_USER", "admin")
    password = os.environ.get("SUPERSET_PASSWORD", "admin")

    s = requests.Session()
    r = s.post(f"{base}/api/v1/security/login",
               json={"username": user, "password": password,
                     "provider": "db", "refresh": True}, timeout=30)
    r.raise_for_status()
    s.headers["Authorization"] = f"Bearer {r.json()['access_token']}"
    r = s.get(f"{base}/api/v1/security/csrf_token/", timeout=30)
    r.raise_for_status()
    s.headers["X-CSRFToken"] = r.json()["result"]
    s.headers["Referer"] = base

    q = {"filters": [{"col": "schema", "opr": "eq", "value": "gold"}],
         "page_size": 100}
    r = s.get(f"{base}/api/v1/dataset/", params={"q": json.dumps(q)}, timeout=30)
    r.raise_for_status()
    datasets = r.json()["result"]
    if not datasets:
        print("No gold datasets registered yet — nothing to refresh "
              "(run visualization/setup_superset_gold.py once).")
        return
    for d in datasets:
        rr = s.put(f"{base}/api/v1/dataset/{d['id']}/refresh", timeout=60)
        rr.raise_for_status()
        print(f"refreshed dataset {d['id']} ({d['table_name']})")


with DAG(
    dag_id="olist_medallion",
    description="Olist end-to-end: Spark bronze -> warehouse raw -> dbt silver/gold -> Superset",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-engineering",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["olist", "medallion", "dbt"],
    doc_md=__doc__,
) as dag:

    ingest_bronze = DockerOperator(
        task_id="ingest_bronze",
        image="bde2020/spark-master:3.3.0-hadoop3.3",
        command=SPARK_SUBMIT,
        docker_url="unix://var/run/docker.sock",
        network_mode="bigdata-net",
        mounts=[Mount(source=HOST_REPO_DIR, target="/app",
                      type="bind", read_only=True)],
        mount_tmp_dir=False,
        auto_remove="force",
        mem_limit="2g",
        execution_timeout=timedelta(minutes=20),
        doc_md="Spark job: 9 CSVs -> immutable bronze Parquet in MinIO (s3a).",
    )

    load_raw = PythonOperator(
        task_id="load_raw",
        python_callable=load_raw_callable,
        execution_timeout=timedelta(minutes=10),
        doc_md="pyarrow + COPY: bronze Parquet -> warehouse `raw` schema, 1:1.",
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            "dbt build "
            f"--project-dir {REPO}/dbt/olist_warehouse "
            f"--profiles-dir {REPO}/dbt/olist_warehouse/profiles"
        ),
        env={
            # repo mount is read-only; keep dbt's artifacts out of it
            "DBT_TARGET_PATH": "/tmp/dbt_target",
            "DBT_LOG_PATH": "/tmp/dbt_logs",
            "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
        },
        execution_timeout=timedelta(minutes=15),
        doc_md="dbt build: silver + gold models AND all schema tests, in DAG order.",
    )

    refresh_superset = PythonOperator(
        task_id="refresh_superset",
        python_callable=refresh_superset_callable,
        execution_timeout=timedelta(minutes=5),
        doc_md="Superset API: metadata refresh of all gold datasets.",
    )

    ingest_bronze >> load_raw >> dbt_build >> refresh_superset
