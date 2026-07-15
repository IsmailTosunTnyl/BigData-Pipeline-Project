"""Otonom pipeline orkestratörü.

Ne yapar:
  1. data/raw altındaki CSV'lerin imzasını (boyut+mtime) manifest ile karşılaştırır.
  2. Değişiklik varsa ingest'i çalıştırır: önce Spark dener, olmazsa DuckDB'ye düşer.
  3. Silver (temizlik/de-dup) ve Gold (star schema) katmanlarını yeniden kurar.
  4. Manifesti günceller; arayüz bu manifest üzerinden tazeliği bilir.

Kullanım:
  python -m pipeline.run_pipeline            # tek sefer, gerekiyorsa çalışır
  python -m pipeline.run_pipeline --force    # her koşulda yeniden kur
  python -m pipeline.run_pipeline --watch 30 # 30 sn'de bir raw'ı izle (daemon)
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from pipeline.config import (
    BRONZE_DIR,
    MANIFEST_PATH,
    PROJECT_ROOT,
    RAW_DIR,
    RAW_TABLES,
)
from pipeline.transform import build_silver_and_gold


def raw_signature() -> dict:
    sig = {}
    for csv_name in RAW_TABLES:
        p = RAW_DIR / csv_name
        if p.exists():
            st = p.stat()
            sig[csv_name] = f"{st.st_size}:{int(st.st_mtime)}"
    return sig


def load_manifest() -> dict:
    if MANIFEST_PATH.exists():
        return json.loads(MANIFEST_PATH.read_text())
    return {}


def save_manifest(sig: dict, engine: str) -> None:
    MANIFEST_PATH.parent.mkdir(parents=True, exist_ok=True)
    MANIFEST_PATH.write_text(
        json.dumps(
            {
                "raw_signature": sig,
                "engine": engine,
                "built_at": datetime.now(timezone.utc).isoformat(),
            },
            indent=2,
        )
    )


def ingest_spark() -> bool:
    """Spark ingest'i ayrı süreçte dener; başarısızsa False döner."""
    result = subprocess.run(
        [sys.executable, str(PROJECT_ROOT / "processing" / "analysis.py")],
        capture_output=True,
        text=True,
        timeout=900,
    )
    if result.returncode == 0:
        print(result.stdout)
        return True
    print("Spark ingest başarısız, DuckDB'ye düşülüyor:")
    print((result.stderr or result.stdout).strip().splitlines()[-1])
    return False


def ingest_duckdb() -> None:
    import duckdb

    con = duckdb.connect()
    BRONZE_DIR.mkdir(parents=True, exist_ok=True)
    for csv_name, table in RAW_TABLES.items():
        src = RAW_DIR / csv_name
        out = BRONZE_DIR / f"{table}.parquet"
        con.execute(
            f"COPY (SELECT * FROM read_csv('{src}', header=true)) "
            f"TO '{out}' (FORMAT PARQUET)"
        )
        n = con.execute(f"SELECT count(*) FROM read_parquet('{out}')").fetchone()[0]
        print(f"  bronze.{table:<22} {n:>9,} satır")
    con.close()


def run(force: bool = False) -> bool:
    """Pipeline'ı çalıştırır; bir şey yapıldıysa True döner."""
    sig = raw_signature()
    if not sig:
        print("data/raw boş — önce scripts/download_dataset.py çalıştırın.")
        return False
    if not force and load_manifest().get("raw_signature") == sig:
        print("Veri güncel, yeniden kurulum gerekmedi.")
        return False

    print("== Ingest (bronze) ==")
    engine = "spark" if ingest_spark() else "duckdb"
    if engine == "duckdb":
        ingest_duckdb()

    print("== Transform (silver + gold) ==")
    build_silver_and_gold()

    save_manifest(sig, engine)
    print(f"✅ Pipeline tamam (engine={engine}).")
    return True


def watch(interval: int) -> None:
    print(f"👀 data/raw {interval} sn aralıkla izleniyor (Ctrl-C ile çık)...")
    while True:
        try:
            run()
        except Exception as exc:  # izleme modunda tek hata daemon'u öldürmesin
            print(f"HATA: {exc}")
        time.sleep(interval)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--watch", type=int, metavar="SANIYE")
    args = parser.parse_args()
    if args.watch:
        watch(args.watch)
    else:
        run(force=args.force)
