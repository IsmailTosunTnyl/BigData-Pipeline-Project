# Custom Airflow image for the Olist pipeline.
#
# dbt gets its OWN virtualenv: dbt-core and Airflow cannot share a
# dependency tree (pip's resolver hits ResolutionTooDeep reconciling them —
# a well-known incompatibility). The venv isolates dbt's resolution
# completely; a symlink puts the `dbt` binary on Airflow's PATH for the
# BashOperator.
#
# The Airflow environment itself only gains what the other tasks need:
#   * docker provider — the ingest task launches a Spark container
#   * pyarrow        — the load task reads bronze Parquet from MinIO

FROM apache/airflow:2.10.5

RUN python -m venv /home/airflow/dbt-venv \
    && /home/airflow/dbt-venv/bin/pip install --no-cache-dir dbt-postgres==1.9.0 \
    && ln -s /home/airflow/dbt-venv/bin/dbt /home/airflow/.local/bin/dbt

RUN pip install --no-cache-dir \
    apache-airflow-providers-docker==3.14.0 \
    pyarrow==16.1.0
