"""
Olist pipeline DAG — Phase 3 orchestration.

Task chain:
  spark_ingest_and_transform >> register_tables >> verify_star_layer

Design: Airflow is a pure orchestrator here. Tasks delegate the actual work
to the already-running containers via `docker exec` (the docker socket is
mounted into the Airflow container). Airflow decides WHEN and IN WHAT ORDER
things run and whether they succeeded; HOW they run stays inside the Spark
containers, which already have the right Spark version, the /app mount and
the cluster configuration. See reports/airflow_notes.md for the trade-offs.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

# `docker run -v` paths are resolved by the docker daemon on the HOST,
# not inside the Airflow container — hence the absolute host path.
REPO_ON_HOST = "/Users/kaan/Desktop/BigData-Pipeline-Project"

# Fails the run if the smallest star table is empty — catches "pipeline
# succeeded but wrote nothing" and "tables not registered" alike.
VERIFY_SQL = """
SELECT MIN(cnt) FROM (
  SELECT COUNT(*) AS cnt FROM dim_customer     UNION ALL
  SELECT COUNT(*) AS cnt FROM dim_seller       UNION ALL
  SELECT COUNT(*) AS cnt FROM dim_product      UNION ALL
  SELECT COUNT(*) AS cnt FROM dim_date         UNION ALL
  SELECT COUNT(*) AS cnt FROM fact_order_items UNION ALL
  SELECT COUNT(*) AS cnt FROM fact_payments    UNION ALL
  SELECT COUNT(*) AS cnt FROM fact_reviews
) t
""".strip().replace("\n", " ")

with DAG(
    dag_id="olist_pipeline",
    description="Olist CSVs -> Spark layered pipeline -> star schema -> verify",
    # Daily in "production"; catchup=False so unpausing does not backfill
    # old intervals. Manual triggers from the UI still work for the demo.
    schedule="@daily",
    start_date=datetime(2026, 7, 1),
    catchup=False,
    default_args={
        "retries": 0,
        "execution_timeout": timedelta(minutes=30),
    },
    tags=["olist", "phase3"],
) as dag:

    # Runs the full layered pipeline (RAW -> CLEANED -> STAR) on the Spark
    # cluster. Safe to re-run: every layer is written with mode("overwrite").
    # hadoop-aws is always on the classpath (cached in the container's ivy
    # repo): the metastore points tables at whichever backend ran last, and
    # even DROP TABLE needs that backend's filesystem class to parse the
    # location — without this, an hdfs run after a minio run fails.
    spark_ingest_and_transform = BashOperator(
        task_id="spark_ingest_and_transform",
        bash_command=(
            "docker exec spark-master /spark/bin/spark-submit "
            "--master spark://spark-master:7077 "
            "--packages org.apache.hadoop:hadoop-aws:3.3.2 "
            "/app/processing/pipeline.py --storage hdfs"
        ),
    )

    # Registers the star tables in the Thrift Server's catalog so Superset
    # sees them. Reuses the same script we run by hand; it shells out to
    # `docker exec spark-thriftserver beeline`, which works here because
    # the Airflow image has the docker CLI and the socket is mounted.
    # The wait loop rides out a thriftserver restart: under memory pressure
    # the kernel OOM-kills it, and with restart: unless-stopped it comes
    # back within a minute — this task should wait, not fail.
    register_tables = BashOperator(
        task_id="register_tables",
        bash_command=(
            "for i in $(seq 1 30); do "
            "docker exec spark-thriftserver /spark/bin/beeline "
            "-u jdbc:hive2://localhost:10000 -e 'SELECT 1;' >/dev/null 2>&1 "
            "&& break; echo 'waiting for thriftserver...'; sleep 10; done\n"
            "python3 /repo/visualization/register_tables.py"
        ),
    )

    # Data quality gate through the SAME interface Superset uses (Thrift),
    # so a green run means the dashboard is actually queryable.
    verify_star_layer = BashOperator(
        task_id="verify_star_layer",
        bash_command=(
            "set -euo pipefail\n"
            "MIN=$(docker exec spark-thriftserver /spark/bin/beeline "
            "-u jdbc:hive2://localhost:10000 --silent=true "
            f"--outputformat=tsv2 -e \"{VERIFY_SQL}\" | tail -1)\n"
            'echo "smallest star table row count: $MIN"\n'
            'test "$MIN" -gt 0'
        ),
    )

    # Optional dbt step (Phase 3 PoC): rebuilds the gold models and runs the
    # dbt tests via the throwaway olist-dbt container (`dbt build` = run +
    # test). The `|| echo` makes it non-blocking on purpose: dbt is additive
    # here — the star schema Superset uses is already verified upstream, so
    # an experimental dbt failure should not turn the whole run red.
    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            "docker run --rm --network bigdata-net "
            "-e DBT_THRIFT_HOST=spark-thriftserver "
            f"-v {REPO_ON_HOST}/dbt_project:/usr/app "
            "olist-dbt:latest build --profiles-dir . "
            "|| echo 'WARNING: optional dbt step failed (non-blocking)'"
        ),
    )

    spark_ingest_and_transform >> register_tables >> verify_star_layer >> dbt_run
