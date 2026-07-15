"""Otomatik rapor üretimi: 7 iş sorusunu çalıştırır, grafikler ve LLM yorumlarıyla
tek dosyalık interaktif HTML + markdown rapor üretir.

Çıktılar:
  reports/auto_report.html  — grafikler gömülü, tarayıcıda açılır / PDF'e yazdırılır
  reports/REPORT_auto.md    — repo teslimi için markdown sürüm (tablolarla)
"""
from __future__ import annotations

import html
import sys
from datetime import datetime
from pathlib import Path

import plotly.express as px

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))
import nl_query
from pipeline import run_pipeline
from pipeline.config import PROJECT_ROOT
from pipeline.transform import BUSINESS_VIEWS, connect

REPORT_DIR = PROJECT_ROOT / "reports"

SECTIONS = {
    "q1_monthly_revenue": "Aylık Gelir",
    "q2_revenue_by_category": "Kategori Bazlı Gelir",
    "q3_top_sellers": "En İyi Satıcılar",
    "q4_sales_by_state": "Eyalet Bazlı Satış",
    "q5_delivery_time_by_state": "Eyalet Bazlı Ortalama Teslimat Süresi",
    "q6_payment_trends": "Ödeme Yöntemi Trendleri",
    "q7_review_score_by_category": "Kategori Bazlı Ortalama Review Skoru",
}

CHART_BUILDERS = {
    "q1_monthly_revenue": lambda df: px.line(df, x="year_month", y="revenue", markers=True),
    "q2_revenue_by_category": lambda df: px.bar(df.head(15), x="category_en", y="revenue"),
    "q3_top_sellers": lambda df: px.bar(df.head(15), x="seller_id", y="revenue",
                                        hover_data=["city", "state"]),
    "q4_sales_by_state": lambda df: px.bar(df, x="state", y="revenue"),
    "q5_delivery_time_by_state": lambda df: px.bar(df, x="state", y="avg_delivery_days"),
    "q6_payment_trends": lambda df: px.line(df, x="year_month", y="total_value",
                                            color="payment_type"),
    "q7_review_score_by_category": lambda df: px.bar(df.head(20), x="category_en", y="avg_score"),
}

ARCH_TEXT = """Boru hattı **medallion (bronze/silver/gold)** mimarisiyle kurulmuştur:
ham CSV'ler Apache Spark ile Parquet'e çevrilir (bronze), temizlik ve
de-duplication uygulanır (silver — geolocation 1.000.163 satırdan 19.015 posta
kodu önekine indirgenir), ardından boyutsal modelleme ile star schema kurulur
(gold: 5 dimension + 4 fact tablosu). Yaklaşım **ELT**'dir: veri önce göle
yüklenir, dönüşümler SQL ile göl üzerinde yapılır. Aşağıdaki yedi iş sorusunun
tamamı yalnızca gold katmandaki fact/dimension join'leriyle yanıtlanmıştır."""


def _layer_stats() -> list[tuple[str, str, int]]:
    con = connect()
    rows = []
    for layer in ("bronze", "silver", "gold"):
        tabs = [
            r[0] for r in con.execute(
                f"SELECT view_name FROM duckdb_views() WHERE view_name LIKE '{layer}_%' ORDER BY 1"
            ).fetchall()
        ]
        for t in tabs:
            n = con.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
            rows.append((layer, t.removeprefix(f"{layer}_"), n))
    con.close()
    return rows


def generate_report(include_llm: bool = True, progress_cb=None):
    """Raporu üretir; (html_yolu, md_yolu) döner. progress_cb(oran, mesaj) alır."""
    def tick(frac, msg):
        if progress_cb:
            progress_cb(frac, msg)

    con = connect()
    manifest = run_pipeline.load_manifest()
    now = datetime.now().strftime("%d.%m.%Y %H:%M")
    # Sağlık kontrolüne güvenme (Ollama model yüklerken geç yanıt verebilir);
    # istenmişse dene — bölüm bazında zaten try/except var.
    use_llm = include_llm

    html_parts = [f"""<!DOCTYPE html><html lang="tr"><head><meta charset="utf-8">
<title>Olist Big Data Pipeline Raporu</title>
<style>
 body {{ font-family: -apple-system, Segoe UI, sans-serif; max-width: 960px;
        margin: 2rem auto; padding: 0 1rem; color: #1a1a2e; line-height: 1.55; }}
 h1 {{ border-bottom: 3px solid #4361ee; padding-bottom: .3rem; }}
 h2 {{ color: #4361ee; margin-top: 2.2rem; }}
 .insight {{ background: #eef2ff; border-left: 4px solid #4361ee;
            padding: .7rem 1rem; border-radius: 6px; margin: .8rem 0; }}
 .meta {{ color: #666; font-size: .9rem; }}
 table {{ border-collapse: collapse; font-size: .85rem; }}
 td, th {{ border: 1px solid #ddd; padding: 4px 10px; text-align: left; }}
 th {{ background: #f0f0f5; }}
</style></head><body>
<h1>Olist E-Ticaret — Big Data Pipeline Raporu</h1>
<p class="meta">Üretim: {now} · Ingest motoru: {manifest.get('engine', '?')} ·
Son pipeline çalışması: {manifest.get('built_at', '?')[:19]} ·
Bu rapor sistem tarafından otomatik üretilmiştir{' (yorumlar: lokal LLM ' + nl_query.MODEL + ')' if use_llm else ''}.</p>
<h2>Mimari Özeti</h2><p>{ARCH_TEXT.replace('**', '')}</p>"""]

    md_parts = [
        "# Olist E-Ticaret — Big Data Pipeline Raporu\n",
        f"> Üretim: {now} · Ingest: {manifest.get('engine', '?')} · "
        f"Bu rapor sistem tarafından otomatik üretilmiştir"
        + (f" (yorumlar: lokal LLM `{nl_query.MODEL}`)." if use_llm else "."),
        "\n## Mimari Özeti\n", ARCH_TEXT,
    ]

    # Katman istatistikleri
    tick(0.05, "Katman istatistikleri toplanıyor...")
    stats = _layer_stats()
    stat_rows = "".join(f"<tr><td>{l}</td><td>{t}</td><td style='text-align:right'>{n:,}</td></tr>"
                        for l, t, n in stats)
    html_parts.append(
        "<h2>Veri Katmanları</h2><table><tr><th>Katman</th><th>Tablo</th>"
        f"<th>Satır</th></tr>{stat_rows}</table>"
    )
    md_parts.append("\n## Veri Katmanları\n\n| Katman | Tablo | Satır |\n|---|---|---:|")
    md_parts.extend(f"| {l} | {t} | {n:,} |" for l, t, n in stats)

    # İş soruları
    for i, (name, title) in enumerate(SECTIONS.items()):
        tick(0.1 + 0.85 * i / len(SECTIONS), f"{title} hazırlanıyor...")
        df = con.execute(BUSINESS_VIEWS[name]).fetchdf()
        fig = CHART_BUILDERS[name](df)
        fig.update_layout(title=title, margin=dict(t=50, b=30), height=420)

        insight = ""
        if use_llm:
            try:
                insight = nl_query.interpret(title, df)
            except Exception:
                insight = ""

        html_parts.append(f"<h2>{i + 1}. {title}</h2>")
        if insight:
            html_parts.append(f'<div class="insight">💡 {html.escape(insight)}</div>')
        html_parts.append(fig.to_html(full_html=False, include_plotlyjs="cdn"))

        md_parts.append(f"\n## {i + 1}. {title}\n")
        if insight:
            md_parts.append(f"> 💡 {insight}\n")
        md_parts.append(df.head(10).to_markdown(index=False))

    html_parts.append("</body></html>")
    con.close()

    REPORT_DIR.mkdir(exist_ok=True)
    html_path = REPORT_DIR / "auto_report.html"
    md_path = REPORT_DIR / "REPORT_auto.md"
    html_path.write_text("\n".join(html_parts), encoding="utf-8")
    md_path.write_text("\n".join(md_parts), encoding="utf-8")
    tick(1.0, "Rapor hazır.")
    return html_path, md_path


if __name__ == "__main__":
    import argparse

    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--no-llm", action="store_true", help="LLM yorumları olmadan üret")
    args = p.parse_args()
    h, m = generate_report(include_llm=not args.no_llm,
                           progress_cb=lambda f, s: print(f"[{f:4.0%}] {s}"))
    print(f"✅ {h}\n✅ {m}")
