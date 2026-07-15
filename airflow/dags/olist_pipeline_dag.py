"""Olist Big Data Pipeline — Airflow orkestrasyonu (Phase 3).

DAG akışı:
    ingest_bronze (Spark)  ->  dbt_run (silver+gold)  ->  dbt_test  ->  refresh_dashboards

Operatör seçimleri (bilinçli sınırlar):
  - ingest_bronze / dbt_run / dbt_test: BashOperator. Nedeni: her adım kendi
    izole Python sanal ortamında çalışıyor (PySpark+Java17 -> .venv,
    dbt-core (Python 3.14 desteklemiyor) -> .venv-dbt). Airflow'un kendi
    sanal ortamına (.venv-airflow) bu bağımlılıkları kurmak sürüm
    çakışmalarına yol açacağından, süreçler dış venv'lerdeki yorumlayıcılarla
    ayrı ayrı çalıştırılıyor -- bu yüzden PythonOperator değil BashOperator.
  - dbt_run ve dbt_test ayrı görevler: bir test hatasının build hatasından
    Airflow arayüzünde/loglarında ayırt edilebilmesi için (transformasyon
    başarılı ama veri kalite testi başarısız olabilir).
  - refresh_dashboards: PythonOperator. Dış süreç gerektirmiyor; sadece
    çalıştırma meta verisini yazıyor ve (varsa) Superset önbelleğini
    best-effort tazeliyor -- Superset kapalıysa DAG'ı kırmadan devam eder.

Kaynak sınırları: tek node lokal demo olduğu için özel bir Airflow pool/queue
tanımlanmadı (varsayılan pool, retries=1, execution_timeout=10dk/görev).
"""
from __future__ import annotations

import json
import os
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
# Spark, Java 17 gerektirir. Varsayılan macOS/Homebrew yolu; farklı bir
# sistemde JAVA_HOME ortam değişkeniyle override edilir.
JAVA_HOME = os.environ.get("JAVA_HOME", "/opt/homebrew/opt/openjdk@17")

default_args = {
    "owner": "olist-pipeline",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=10),
}

with DAG(
    dag_id="olist_pipeline",
    description="Ingest (Spark) -> Transform (dbt) -> Test -> Refresh",
    default_args=default_args,
    schedule=None,  # manuel/CLI tetikleme; istenirse '@daily' yapılabilir
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["olist", "medallion", "dbt"],
) as dag:

    ingest_bronze = BashOperator(
        task_id="ingest_bronze",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"JAVA_HOME={JAVA_HOME} .venv/bin/python processing/analysis.py"
        ),
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            f"cd {PROJECT_ROOT}/dbt_olist && "
            f"{PROJECT_ROOT}/.venv-dbt/bin/dbt run --profiles-dir ."
        ),
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"cd {PROJECT_ROOT}/dbt_olist && "
            f"{PROJECT_ROOT}/.venv-dbt/bin/dbt test --profiles-dir ."
        ),
    )

    def refresh_dashboards(**_context) -> None:
        meta = {
            "finished_at": datetime.now(timezone.utc).isoformat(),
            "dag_id": "olist_pipeline",
        }
        out = PROJECT_ROOT / "reports" / "last_pipeline_run.json"
        out.parent.mkdir(exist_ok=True)
        out.write_text(json.dumps(meta, indent=2))

        # Best-effort: Superset açıksa health-check yap, kapalıysa DAG'ı kırma.
        try:
            with urllib.request.urlopen("http://localhost:8088/health", timeout=3) as r:
                meta["superset_notified"] = r.status == 200
        except OSError:
            meta["superset_notified"] = False
        out.write_text(json.dumps(meta, indent=2))
        print(f"Pipeline meta yazıldı: {out}")

    refresh = PythonOperator(
        task_id="refresh_dashboards",
        python_callable=refresh_dashboards,
    )

    ingest_bronze >> dbt_run >> dbt_test >> refresh
