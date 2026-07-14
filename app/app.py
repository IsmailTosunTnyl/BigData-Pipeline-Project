"""Otonom görselleştirme arayüzü.

Arkasındaki otomasyon:
  * Açılışta data/raw imzası manifest ile karşılaştırılır; veri bayatsa
    pipeline (ingest -> silver -> gold) otomatik tetiklenir.
  * Seçilen her tablo için kolon tipleri çıkarılır ve uygun grafikler
    (zaman serisi, bar, histogram, harita) otomatik üretilir.

Çalıştırma:
  .venv/bin/streamlit run app/app.py
"""
from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))
from pipeline import run_pipeline
from pipeline.config import BRONZE_DIR, GOLD_DIR, LAKE_DIR, SILVER_DIR
from pipeline.transform import BUSINESS_VIEWS, connect
from streaming import manager as stream_manager

STREAM_DIR = LAKE_DIR / "streaming"

st.set_page_config(page_title="Olist Otonom Pipeline", page_icon="🛰️", layout="wide")

LAYER_DIRS = {"bronze": BRONZE_DIR, "silver": SILVER_DIR, "gold": GOLD_DIR}
MAX_VIZ_ROWS = 100_000  # görselleştirme için örnekleme sınırı

QUESTION_TITLES = {
    "q1_monthly_revenue": "Aylık Gelir",
    "q2_revenue_by_category": "Kategori Bazlı Gelir",
    "q3_top_sellers": "En İyi Satıcılar",
    "q4_sales_by_state": "Eyalet Bazlı Satış",
    "q5_delivery_time_by_state": "Eyalet Bazlı Ortalama Teslimat Süresi",
    "q6_payment_trends": "Ödeme Yöntemi Trendleri",
    "q7_review_score_by_category": "Kategori Bazlı Ortalama Review Skoru",
}


# ------------------------------------------------------------ veri erişimi --
def manifest_key() -> str:
    return run_pipeline.load_manifest().get("built_at", "never")


@st.cache_data(show_spinner=False)
def list_tables(_key: str) -> dict[str, list[str]]:
    out = {}
    for layer, d in LAYER_DIRS.items():
        if d.exists():
            out[layer] = sorted(
                p.stem if p.is_file() else p.name
                for p in d.iterdir()
                if p.suffix == ".parquet" or p.is_dir()
            )
    return out


@st.cache_data(show_spinner="Tablo okunuyor...")
def load_table(layer: str, table: str, _key: str) -> pd.DataFrame:
    path = LAYER_DIRS[layer] / table
    glob = f"{path}/*.parquet" if path.is_dir() else f"{path}.parquet"
    con = connect()
    n = con.execute(f"SELECT count(*) FROM read_parquet('{glob}')").fetchone()[0]
    sample = f"USING SAMPLE {MAX_VIZ_ROWS} ROWS" if n > MAX_VIZ_ROWS else ""
    df = con.execute(f"SELECT * FROM read_parquet('{glob}') {sample}").fetchdf()
    df.attrs["total_rows"] = n
    return df


@st.cache_data(show_spinner="Sorgu çalışıyor...")
def run_view(name: str, _key: str) -> pd.DataFrame:
    con = connect()
    return con.execute(BUSINESS_VIEWS[name]).fetchdf()


# ------------------------------------------------- otomatik grafik üretimi --
def classify_columns(df: pd.DataFrame) -> dict[str, list[str]]:
    cols = {"temporal": [], "numeric": [], "categorical": [], "geo": [], "id": []}
    for c in df.columns:
        s = df[c]
        lc = c.lower()
        if pd.api.types.is_datetime64_any_dtype(s):
            cols["temporal"].append(c)
        elif lc in ("lat", "lng", "latitude", "longitude") or "geolocation_lat" in lc or "geolocation_lng" in lc:
            cols["geo"].append(c)
        elif pd.api.types.is_numeric_dtype(s):
            if s.nunique() > 2 and not lc.endswith(("_key", "_id")):
                cols["numeric"].append(c)
        elif s.nunique(dropna=True) <= 50:
            cols["categorical"].append(c)
        else:
            cols["id"].append(c)
    return cols


def auto_charts(df: pd.DataFrame, table: str) -> list:
    """Kolon tiplerine göre en anlamlı grafikleri otomatik seçer."""
    cols = classify_columns(df)
    charts = []

    if cols["temporal"] and cols["numeric"]:
        t, n = cols["temporal"][0], cols["numeric"][0]
        m = df.set_index(t)[n].resample("ME").sum().reset_index()
        charts.append(px.line(m, x=t, y=n, title=f"{n} — aylık toplam ({t})"))
    elif cols["temporal"]:
        t = cols["temporal"][0]
        m = df.set_index(t).resample("ME").size().reset_index(name="adet")
        charts.append(px.area(m, x=t, y="adet", title=f"Aylık kayıt sayısı ({t})"))

    for c in cols["categorical"][:2]:
        top = df[c].value_counts().head(15).reset_index()
        charts.append(px.bar(top, x=c, y="count", title=f"{c} dağılımı (top 15)"))

    for n in cols["numeric"][:2]:
        charts.append(px.histogram(df, x=n, nbins=40, title=f"{n} histogramı"))

    lat = next((c for c in cols["geo"] if "lat" in c.lower()), None)
    lng = next((c for c in cols["geo"] if "ln" in c.lower()), None)
    if lat and lng:
        geo = df.sample(min(len(df), 15_000), random_state=0)
        color = cols["categorical"][0] if cols["categorical"] else None
        fig = px.scatter_map(geo, lat=lat, lon=lng, color=color, zoom=3,
                             title=f"{table} — coğrafi dağılım")
        fig.update_layout(map_style="open-street-map", height=550)
        charts.append(fig)

    return charts


# ------------------------------------------------------------------ yan bar --
with st.sidebar:
    st.title("🛰️ Otonom Pipeline")
    mani = run_pipeline.load_manifest()
    stale = mani.get("raw_signature") != run_pipeline.raw_signature()

    if mani:
        st.caption(f"Son kurulum: {mani.get('built_at', '?')[:19]}")
        st.caption(f"Ingest motoru: **{mani.get('engine', '?')}**")
    st.info("Veri bayat — yeniden kurulmalı." if stale else "Veri güncel ✅")

    auto_mode = st.toggle("Otonom mod (bayatsa otomatik kur)", value=True)
    force = st.button("🔄 Pipeline'ı şimdi çalıştır", use_container_width=True)

    if force or (auto_mode and stale):
        with st.status("Pipeline çalışıyor...", expanded=True) as s:
            run_pipeline.run(force=force)
            s.update(label="Pipeline tamamlandı ✅", state="complete")
        st.cache_data.clear()
        st.rerun()

key = manifest_key()

# ------------------------------------------------------------------ sayfalar --
tab_q, tab_explore, tab_live, tab_llm, tab_schema = st.tabs(
    ["📊 İş Soruları", "🔎 Tablo Gezgini", "🔴 Canlı Akış", "🤖 Akıllı Sorgu", "⭐ Star Schema"]
)

with tab_q:
    st.header("7 İş Sorusu — Star Schema Üzerinden")

    with st.expander("📝 Otomatik rapor üret (HTML + Markdown)"):
        import nl_query as _nlq
        import report_gen

        st.caption(
            "Tüm iş soruları çalıştırılır, interaktif grafiklerle tek dosyalık HTML rapor "
            "ve repo teslimi için Markdown üretilir; her bölüme lokal LLM içgörü yazar."
        )
        with_llm = st.checkbox(
            "LLM yorumları ekle (7 bölüm × ~30 sn sürer)",
            value=_nlq.ollama_up(),
            disabled=not _nlq.ollama_up(),
        )
        if st.button("📝 Raporu oluştur", use_container_width=True):
            bar = st.progress(0.0, text="Başlıyor...")
            html_path, md_path = report_gen.generate_report(
                include_llm=with_llm,
                progress_cb=lambda f, msg: bar.progress(f, text=msg),
            )
            st.session_state["report_paths"] = (str(html_path), str(md_path))
        if "report_paths" in st.session_state:
            hp, mp = st.session_state["report_paths"]
            d1, d2 = st.columns(2)
            d1.download_button(
                "⬇️ HTML raporu indir",
                Path(hp).read_bytes(),
                file_name="auto_report.html",
                mime="text/html",
                use_container_width=True,
            )
            d2.download_button(
                "⬇️ Markdown raporu indir",
                Path(mp).read_bytes(),
                file_name="REPORT_auto.md",
                mime="text/markdown",
                use_container_width=True,
            )
            st.caption(f"Dosyalar ayrıca kaydedildi: `{hp}` · `{mp}`")

    pick = st.multiselect(
        "Gösterilecek sorular",
        list(QUESTION_TITLES),
        default=list(QUESTION_TITLES)[:4],
        format_func=QUESTION_TITLES.get,
    )
    for name in pick:
        df = run_view(name, key)
        st.subheader(QUESTION_TITLES[name])
        c1, c2 = st.columns([3, 2])
        with c1:
            if name == "q1_monthly_revenue":
                st.plotly_chart(px.line(df, x="year_month", y="revenue", markers=True))
            elif name == "q2_revenue_by_category":
                st.plotly_chart(px.bar(df.head(15), x="category_en", y="revenue"))
            elif name == "q3_top_sellers":
                st.plotly_chart(px.bar(df.head(15), x="seller_id", y="revenue",
                                       hover_data=["city", "state"]))
            elif name == "q4_sales_by_state":
                st.plotly_chart(px.bar(df, x="state", y="revenue"))
            elif name == "q5_delivery_time_by_state":
                st.plotly_chart(px.bar(df, x="state", y="avg_delivery_days"))
            elif name == "q6_payment_trends":
                st.plotly_chart(px.line(df, x="year_month", y="total_value",
                                        color="payment_type"))
            elif name == "q7_review_score_by_category":
                st.plotly_chart(px.bar(df.head(20), x="category_en", y="avg_score"))
        with c2:
            st.dataframe(df, height=380, use_container_width=True)

with tab_explore:
    st.header("Tablo Gezgini — Seç, Gerisi Otomatik")
    tables = list_tables(key)
    c1, c2 = st.columns(2)
    layer = c1.selectbox("Katman", list(tables), index=len(tables) - 1)
    table = c2.selectbox("Tablo", tables[layer])

    df = load_table(layer, table, key)
    total = df.attrs.get("total_rows", len(df))
    st.caption(
        f"{total:,} satır × {len(df.columns)} kolon"
        + (f" (görselleştirme için {len(df):,} satır örneklendi)" if len(df) < total else "")
    )

    st.dataframe(df.head(200), use_container_width=True)

    with st.expander("📋 Otomatik veri profili"):
        prof = pd.DataFrame({
            "tip": df.dtypes.astype(str),
            "null %": (df.isna().mean() * 100).round(1),
            "benzersiz": df.nunique(),
        })
        st.dataframe(prof, use_container_width=True)

    st.subheader("Otomatik üretilen grafikler")
    charts = auto_charts(df, table)
    if not charts:
        st.info("Bu tablo için otomatik grafik önerisi bulunamadı.")
    for i in range(0, len(charts), 2):
        row = st.columns(2)
        for j, fig in enumerate(charts[i:i + 2]):
            with row[j]:
                st.plotly_chart(fig, use_container_width=True)

with tab_live:
    st.header("Canlı Akış — Kafka + Spark Structured Streaming")
    st.caption(
        "Tarihsel Olist siparişleri Kafka'ya gerçek zamanlı akış gibi replay edilir; "
        "Spark Structured Streaming 30 sn'lik pencerelerde canlı agregasyon üretir."
    )

    import socket

    def kafka_up() -> bool:
        try:
            with socket.create_connection(("localhost", 9092), timeout=1):
                return True
        except OSError:
            return False

    stat = stream_manager.status()
    broker_ok = kafka_up()
    c1, c2, c3 = st.columns(3)
    c1.metric("Kafka broker", "🟢 açık" if broker_ok else "🔴 kapalı")
    c2.metric("Producer (replay)", "🟢 çalışıyor" if stat["producer"] else "⚪ durdu")
    c3.metric("Spark streaming", "🟢 çalışıyor" if stat["stream_job"] else "⚪ durdu")

    if not broker_ok:
        st.warning("Kafka kapalı. Başlatmak için: `docker compose -f docker/docker-compose-kafka.yml up -d`")

    b1, b2 = st.columns(2)
    if b1.button("▶️ Simülasyonu başlat", disabled=not broker_ok, use_container_width=True):
        stream_manager.start("stream_job")
        stream_manager.start("producer")
        st.rerun()
    if b2.button("⏹️ Simülasyonu durdur", use_container_width=True):
        stream_manager.stop("producer")
        stream_manager.stop("stream_job")
        st.rerun()

    with st.expander("📜 Süreç logları"):
        lc1, lc2 = st.columns(2)
        lc1.code(stream_manager.tail_log("producer"), language="text")
        lc2.code(stream_manager.tail_log("stream_job"), language="text")

    @st.fragment(run_every=3)
    def live_dashboard():
        def read_snap(name):
            p = STREAM_DIR / f"{name}.parquet"
            if not p.exists():
                return None
            try:
                return pd.read_parquet(p)
            except Exception:
                return None  # snapshot tam o anda yazılıyor olabilir

        timeline = read_snap("timeline")
        by_state = read_snap("by_state")
        by_category = read_snap("by_category")

        if timeline is None:
            st.info("Henüz akış verisi yok — simülasyonu başlatın (Spark job'ın ilk açılışı ~30 sn sürer).")
            return

        total_rev = timeline["revenue"].sum()
        total_ev = int(timeline["events"].sum())
        m1, m2, m3 = st.columns(3)
        m1.metric("Toplam olay", f"{total_ev:,}")
        m2.metric("Toplam gelir (R$)", f"{total_rev:,.0f}")
        m3.metric(
            "Son güncelleme",
            pd.Timestamp.fromtimestamp((STREAM_DIR / 'timeline.parquet').stat().st_mtime).strftime("%H:%M:%S"),
        )

        st.plotly_chart(
            px.area(timeline.sort_values("window_start"), x="window_start", y="revenue",
                    title="Gelir — 30 sn'lik pencereler"),
            use_container_width=True,
        )
        g1, g2 = st.columns(2)
        if by_state is not None:
            g1.plotly_chart(
                px.bar(by_state.nlargest(15, "revenue"), x="state", y="revenue",
                       title="Eyalet bazında canlı gelir"),
                use_container_width=True,
            )
        if by_category is not None:
            g2.plotly_chart(
                px.bar(by_category.nlargest(15, "revenue"), x="category", y="revenue",
                       title="Kategori bazında canlı gelir"),
                use_container_width=True,
            )

    live_dashboard()

with tab_llm:
    st.header("Akıllı Sorgu — Doğal Dilden SQL (Lokal LLM)")

    import nl_query

    st.caption(
        f"Sorunu Türkçe yaz; lokal model (**{nl_query.MODEL}**, Ollama) star schema üzerinde "
        "DuckDB SQL'i üretir, çalıştırır ve grafikler. Veri makineden dışarı çıkmaz."
    )
    if not nl_query.ollama_up():
        st.error("Ollama çalışmıyor. Terminalde `ollama serve` (veya Ollama uygulamasını) başlatın.")

    @st.cache_data(show_spinner=False)
    def schema_doc(_key: str) -> str:
        return nl_query.build_schema_doc()

    examples = [
        "2018'de en çok gelir getiren 10 kategori hangileri?",
        "Aylara göre ortalama teslimat süresi nasıl değişmiş?",
        "Taksit sayısına göre ortalama ödeme tutarı nedir?",
        "Review skoru 2'nin altında olan kategorilerde ortalama teslimat süresi kaç gün?",
    ]
    ex_cols = st.columns(len(examples))
    for col, ex in zip(ex_cols, examples):
        if col.button(ex, use_container_width=True):
            st.session_state["nl_question"] = ex

    question = st.text_input(
        "Soru",
        key="nl_question",
        placeholder="ör. Eyaletlere göre ortalama sipariş tutarını göster",
    )

    if st.button("🤖 Sorgula", type="primary") and question.strip():
        if not nl_query.ollama_up():
            st.error("Ollama çalışmıyor — önce `ollama serve` ile başlatın.")
        else:
            try:
                with st.spinner(f"{nl_query.MODEL} SQL üretiyor (lokal, ilk çağrı ~1-2 dk sürebilir)..."):
                    spec, df = nl_query.ask(question, schema_doc(key))
                insight = None
                try:
                    with st.spinner("Sonuç yorumlanıyor..."):
                        insight = nl_query.interpret(question, df)
                except Exception:
                    pass  # içgörü üretilemezse sorgu sonucu yine de gösterilir
                st.session_state["nl_result"] = (spec, df, insight)
            except Exception as exc:
                st.error(f"Sorgu başarısız: {exc}")

    if "nl_result" in st.session_state:
        spec, df, insight = st.session_state["nl_result"]
        if insight:
            st.info(f"💡 **İçgörü:** {insight}")
        st.success(spec["explanation"])
        st.code(spec["sql"], language="sql")
        st.dataframe(df, use_container_width=True, height=300)

        chart = spec.get("chart", {})
        t, x, y = chart.get("type"), chart.get("x"), chart.get("y")
        color = chart.get("color")
        kw = {"color": color} if color and color in df.columns else {}
        fig = None
        if not df.empty and x in df.columns and y in df.columns:
            if t == "line":
                fig = px.line(df, x=x, y=y, markers=True, **kw)
            elif t == "bar":
                fig = px.bar(df.head(30), x=x, y=y, **kw)
            elif t == "area":
                fig = px.area(df, x=x, y=y, **kw)
            elif t == "scatter":
                fig = px.scatter(df, x=x, y=y, **kw)
            elif t == "pie":
                fig = px.pie(df, names=x, values=y)
        if fig:
            st.plotly_chart(fig, use_container_width=True)

with tab_schema:
    st.header("Mimari ve Star Schema")
    st.markdown("""
```
Kaggle CSV (raw)
   │  Spark ingest (fallback: DuckDB)
   ▼
BRONZE  — ham verinin birebir Parquet kopyası
   │  temizlik: de-duplication, tip düzeltme, kategori çevirisi
   ▼
SILVER  — analiz edilebilir temiz tablolar
   │  boyutsal modelleme (star schema)
   ▼
GOLD    — fact_order_items · fact_orders · fact_payments · fact_reviews
          dim_date · dim_customer · dim_seller · dim_product · dim_geo
   │
   ▼
Bu arayüz + Superset (7 iş sorusu hazır görünüm olarak)
```

**Fact tabloları** ölçümleri taşır (fiyat, navlun, ödeme tutarı, review skoru,
teslimat süresi); **dimension tabloları** bu ölçümlerin hangi eksende
dilimleneceğini tanımlar (tarih, müşteri/eyalet, satıcı, ürün/kategori, coğrafya).

| İş Sorusu | Fact | Dimension |
|---|---|---|
| Aylık gelir | fact_order_items | dim_date |
| Kategori bazlı gelir | fact_order_items | dim_product |
| En iyi satıcılar | fact_order_items | dim_seller |
| Eyalet bazlı satış | fact_order_items | dim_customer |
| Eyalet bazlı teslimat süresi | fact_orders | dim_customer |
| Ödeme yöntemi trendleri | fact_payments | dim_date |
| Kategori bazlı review skoru | fact_reviews (+fact_order_items) | dim_product |
""")
