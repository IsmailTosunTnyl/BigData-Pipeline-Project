"""Olist sipariş kalemlerini Kafka'ya gerçek zamanlı akış gibi replay eder.

Tarihsel veri (silver katmanı) sipariş sırasına göre okunur ve her kayıt,
o anki zaman damgasıyla `olist_orders` topic'ine JSON olarak basılır —
yani 2017-2018 verisi "şu an oluyormuş" gibi simüle edilir.

Kullanım:
  python streaming/producer.py --eps 20            # saniyede ~20 olay
  python streaming/producer.py --eps 50 --limit 5000
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from pipeline.config import SILVER_DIR

TOPIC = "olist_orders"
BOOTSTRAP = "localhost:9092"


def load_events(limit: int | None):
    """Sipariş kalemi graininde olayları tarihsel sırayla döner."""
    import duckdb

    con = duckdb.connect()
    sql = f"""
        SELECT
            oi.order_id,
            oi.order_item_id,
            c.customer_state              AS state,
            coalesce(p.category_en, 'unknown') AS category,
            oi.price,
            oi.freight_value,
            oi.price + oi.freight_value   AS gross_revenue
        FROM read_parquet('{SILVER_DIR}/order_items.parquet') oi
        JOIN read_parquet('{SILVER_DIR}/orders.parquet') o USING (order_id)
        JOIN read_parquet('{SILVER_DIR}/customers.parquet') c USING (customer_id)
        LEFT JOIN read_parquet('{SILVER_DIR}/products.parquet') p USING (product_id)
        ORDER BY o.order_purchase_timestamp
    """
    if limit:
        sql += f" LIMIT {limit}"
    return con.execute(sql).fetchall(), [d[0] for d in con.description]


def run(eps: float, limit: int | None) -> None:
    from confluent_kafka import Producer

    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "linger.ms": 50,
    })
    rows, cols = load_events(limit)
    print(f"{len(rows):,} olay {TOPIC} topic'ine ~{eps}/sn hızla basılıyor...")

    sent = 0
    delay = 1.0 / eps
    try:
        for row in rows:
            event = dict(zip(cols, row))
            event["event_ts"] = datetime.now(timezone.utc).isoformat()
            producer.produce(
                TOPIC,
                key=event["order_id"],
                value=json.dumps(event, default=str),
            )
            sent += 1
            if sent % 500 == 0:
                producer.flush(5)
                print(f"  {sent:,} olay gönderildi")
            time.sleep(delay)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush(10)
        print(f"✅ Toplam {sent:,} olay gönderildi.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--eps", type=float, default=20, help="saniyedeki olay sayısı")
    parser.add_argument("--limit", type=int, default=None, help="en fazla N olay")
    args = parser.parse_args()
    run(args.eps, args.limit)
