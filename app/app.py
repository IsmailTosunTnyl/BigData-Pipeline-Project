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

import gzip
import json
import sys
import urllib.request
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))
from pipeline import delivery_model, run_pipeline
from pipeline.config import BRONZE_DIR, GOLD_DIR, LAKE_DIR, SILVER_DIR
from pipeline.transform import BUSINESS_VIEWS, connect
from streaming import manager as stream_manager
from ui_theme import SERIES, apply_plot_theme, architecture_flow, inject_css, page_intro

STREAM_DIR = LAKE_DIR / "streaming"

st.set_page_config(page_title="Olist Otonom Pipeline", page_icon="🛰️", layout="wide")

apply_plot_theme()
px.defaults.template = "control_room"
px.defaults.color_discrete_sequence = SERIES
inject_css()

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


@st.cache_data(show_spinner=False)
def product_categories(_key: str) -> list[str]:
    con = connect()
    df = con.execute(
        f"select distinct category_en from read_parquet('{GOLD_DIR}/dim_product.parquet') "
        "where category_en is not null order by 1"
    ).fetchdf()
    return df["category_en"].tolist()


@st.cache_data(show_spinner="Düşük puanlı yorumlar sorgulanıyor...")
def low_score_comments(category: str | None, _key: str, limit: int = 60) -> list[str]:
    """1-2 yıldızlı, yorum metni olan review'ları (opsiyonel kategori filtresiyle) çeker."""
    con = connect()
    reviews_glob = f"{BRONZE_DIR}/reviews/*.parquet"
    items = f"{GOLD_DIR}/fact_order_items.parquet"
    products = f"{GOLD_DIR}/dim_product.parquet"
    where_cat = "and p.category_en = ?" if category else ""
    sql = f"""
        select distinct r.review_comment_message as msg
        from read_parquet('{reviews_glob}') r
        join read_parquet('{items}') foi on r.order_id = foi.order_id
        join read_parquet('{products}') p on foi.product_id = p.product_id
        where r.review_score <= 2
          and r.review_comment_message is not null
          and length(trim(r.review_comment_message)) > 0
          {where_cat}
        order by random()
        limit {limit}
    """
    params = [category] if category else []
    return con.execute(sql, params).fetchdf()["msg"].tolist()


@st.cache_data(show_spinner=False)
def overview_kpis(_key: str) -> dict:
    con = connect()
    orders = str(GOLD_DIR / "fact_orders.parquet")
    items = str(GOLD_DIR / "fact_order_items.parquet")
    reviews = str(GOLD_DIR / "fact_reviews.parquet")
    sellers = str(GOLD_DIR / "dim_seller.parquet")
    dates = str(GOLD_DIR / "dim_date.parquet")
    row = con.execute(f"""
        select
            (select count(*) from read_parquet('{orders}')) as n_orders,
            (select sum(gross_revenue) from read_parquet('{items}')
                where order_status not in ('canceled', 'unavailable')) as revenue,
            (select avg(review_score) from read_parquet('{reviews}')) as avg_score,
            (select count(*) from read_parquet('{sellers}')) as n_sellers,
            (select min(d.full_date) from read_parquet('{orders}') o
                join read_parquet('{dates}') d on o.purchase_date_key = d.date_key) as min_date,
            (select max(d.full_date) from read_parquet('{orders}') o
                join read_parquet('{dates}') d on o.purchase_date_key = d.date_key) as max_date
    """).fetchone()
    return dict(zip(
        ["n_orders", "revenue", "avg_score", "n_sellers", "min_date", "max_date"], row
    ))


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


# ---------------------------------------------------------- Brezilya haritası --
GEOJSON_PATH = LAKE_DIR / "geo" / "brazil_states.geojson"
GEOJSON_URL = (
    "https://raw.githubusercontent.com/codeforgermany/click_that_hood/main/"
    "public/data/brazil-states.geojson"
)
# Not: IBGE'nin resmi "qualidade=minima" API'si denenmişti ama geometrisi ters
# halka yönüyle (winding order) geliyor -> Plotly/d3 çoğu eyaleti boyamıyor,
# yalnızca 1 eyalet şans eseri doğru render oluyordu. click_that_hood'un
# geojson'u zaten bu tip Plotly choropleth örneklerinde yaygın kullanılıyor,
# doğru yönde ve `sigla` alanında Olist'teki 2 harfli eyalet koduyla birebir
# eşleşiyor (IBGE numerik kod eşlemesine bile gerek kalmıyor).


@st.cache_resource(show_spinner="Brezilya harita sınırları indiriliyor...")
def load_brazil_geojson() -> dict | None:
    """Eyalet sınırları geojson'ını indirir, diske önbellekler."""
    try:
        GEOJSON_PATH.parent.mkdir(parents=True, exist_ok=True)
        if not GEOJSON_PATH.exists():
            with urllib.request.urlopen(GEOJSON_URL, timeout=20) as resp:
                raw = resp.read()
            if raw[:2] == b"\x1f\x8b":  # bazı sunucular Accept-Encoding istemeden gzip'liyor
                raw = gzip.decompress(raw)
            GEOJSON_PATH.write_bytes(raw)
        return json.loads(GEOJSON_PATH.read_bytes())
    except OSError:
        return None  # internet yok/erişilemiyor -> çağıran taraf bar chart'a düşer


def state_choropleth(df: pd.DataFrame, state_col: str, value_col: str, title: str,
                      color_scale: str = "Purples"):
    """Eyalet bazlı bir metriği Brezilya haritasında renk yoğunluğu olarak çizer."""
    geo = load_brazil_geojson()
    if geo is None:
        return None
    fig = px.choropleth(
        df, geojson=geo, locations=state_col, featureidkey="properties.sigla",
        color=value_col, color_continuous_scale=color_scale,
        hover_name=state_col, title=title,
    )
    fig.update_geos(fitbounds="locations", visible=False)
    fig.update_layout(height=520, margin=dict(l=0, r=0, t=40, b=0))
    return fig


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
    st.markdown('<div class="section-kicker" style="color:#82BDB6;margin-top:.5rem">OLIST / CONTROL ROOM</div>', unsafe_allow_html=True)
    st.title("Data Operations")
    mani = run_pipeline.load_manifest()
    stale = mani.get("raw_signature") != run_pipeline.raw_signature()

    if mani:
        st.caption(f"Son kurulum: {mani.get('built_at', '?')[:19]}")
        st.caption(f"Ingest motoru: **{mani.get('engine', '?')}**")
    st.info("Yeniden kurulum gerekiyor" if stale else "Tüm veri katmanları güncel")

    auto_mode = st.toggle("Otonom mod (bayatsa otomatik kur)", value=True)
    force = st.button("Pipeline'ı çalıştır", use_container_width=True)

    if force or (auto_mode and stale):
        with st.status("Pipeline çalışıyor...", expanded=True) as s:
            run_pipeline.run(force=force)
            s.update(label="Pipeline tamamlandı ✅", state="complete")
        st.cache_data.clear()
        st.rerun()

key = manifest_key()

# ------------------------------------------------------------------ sayfalar --
tab_home, tab_q, tab_explore, tab_live, tab_llm, tab_delay, tab_schema = st.tabs(
    ["Genel Bakış", "İş Analizleri", "Veri Gezgini", "Canlı Operasyon",
     "AI Analisti", "Risk Tahmini", "Veri Modeli"]
)

with tab_home:
    st.markdown(
        """
        <div class="hero-card">
        <div class="eyebrow">DATA OPERATIONS / OVERVIEW</div>
        <h1>Veriden karara giden hattın kontrol merkezi.</h1>
        <p>Ham kaynaktan analitik modele uzanan akışı izle, iş sonuçlarını araştır
        ve operasyon sinyallerine tek çalışma alanından yanıt ver.</p>
        </div>
        """,
        unsafe_allow_html=True,
    )

    kpi = overview_kpis(key)
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Toplam Sipariş", f"{kpi['n_orders']:,}")
    c2.metric("Toplam Gelir (R$)", f"{kpi['revenue']:,.0f}")
    c3.metric("Ort. Review Skoru", f"{kpi['avg_score']:.2f} / 5")
    c4.metric("Aktif Satıcı", f"{kpi['n_sellers']:,}")
    st.markdown(f'<span class="status-chip">Veri aralığı&nbsp; {kpi["min_date"]} — {kpi["max_date"]}</span>', unsafe_allow_html=True)

    st.subheader("Neyi nerede bulursun?")
    nav = [
        ("İş Analizleri", "7 iş sorusunun star schema üzerinden hazır grafikleri; "
                          "tek tıkla HTML/Markdown rapor üretimi."),
        ("Veri Gezgini", "Bronze/Silver/Gold katmanındaki herhangi bir tabloyu "
                            "seç, kolonlara göre otomatik grafik önerileri gelsin."),
        ("Canlı Operasyon", "Kafka + Spark Structured Streaming ile gerçek zamanlı "
                         "sipariş simülasyonu ve 30 sn'lik canlı agregasyonlar."),
        ("AI Analisti", "Türkçe soru yaz, lokal LLM DuckDB SQL üretip çalıştırsın "
                           "ve sonucu yorumlasın — veri hiç dışarı çıkmaz."),
        ("Risk Tahmini", "Eyalet/kategori/fiyat gir, sklearn modeli bu siparişin "
                               "gecikme olasılığını tahmin etsin."),
        ("Veri Modeli", "Medallion mimarisi (Bronze→Silver→Gold) ve fact/dimension "
                          "tablolarının iş sorularıyla eşleşmesi."),
    ]
    for start in range(0, len(nav), 3):
        cols = st.columns(3)
        for col, (title, desc) in zip(cols, nav[start:start + 3]):
            with col:
                st.markdown(
                    f'<div class="nav-card"><h4>{title}</h4><p>{desc}</p></div>',
                    unsafe_allow_html=True,
                )

with tab_q:
    page_intro("BUSINESS INTELLIGENCE", "İş analizleri",
               "Yedi temel iş sorusunu aynı görsel dilde karşılaştırın; grafikten ham kayda kontrollü biçimde derinleşin.")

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
                view = st.radio("Görünüm", ["🗺️ Harita", "📊 Bar"], horizontal=True,
                                 key=f"view_{name}")
                fig = state_choropleth(df, "state", "revenue", "Eyalet Bazlı Gelir") \
                    if view == "🗺️ Harita" else None
                st.plotly_chart(fig if fig else px.bar(df, x="state", y="revenue"),
                                use_container_width=True)
                if view == "🗺️ Harita" and fig is None:
                    st.caption("Harita verisi indirilemedi (internet yok) — bar chart gösteriliyor.")
            elif name == "q5_delivery_time_by_state":
                view = st.radio("Görünüm", ["🗺️ Harita", "📊 Bar"], horizontal=True,
                                 key=f"view_{name}")
                fig = state_choropleth(df, "state", "avg_delivery_days",
                                        "Eyalet Bazlı Ortalama Teslimat Süresi (gün)", "OrRd") \
                    if view == "🗺️ Harita" else None
                st.plotly_chart(fig if fig else px.bar(df, x="state", y="avg_delivery_days"),
                                use_container_width=True)
                if view == "🗺️ Harita" and fig is None:
                    st.caption("Harita verisi indirilemedi (internet yok) — bar chart gösteriliyor.")
            elif name == "q6_payment_trends":
                st.plotly_chart(px.line(df, x="year_month", y="total_value",
                                        color="payment_type"))
            elif name == "q7_review_score_by_category":
                st.plotly_chart(px.bar(df.head(20), x="category_en", y="avg_score"))
        with c2:
            st.dataframe(df, height=380, use_container_width=True)

    st.divider()
    st.subheader("😠 Şikayet Analizi — Düşük Puanlı Yorumlar (Lokal LLM)")
    st.caption(
        "`review_comment_message` (Portekizce, şu ana kadar hiçbir tabloda kullanılmıyordu) "
        "1-2 yıldızlı yorumlardan örneklenip lokal modele (Ollama) özetletilir; "
        "çıktı en çok tekrar eden 3-5 şikayet teması olarak Türkçe döner."
    )
    import nl_query as _nlq_c

    cat_pick = st.selectbox(
        "Kategori (opsiyonel filtre)",
        ["(Tüm kategoriler)"] + product_categories(key),
        key="complaint_category",
    )
    cat_filter = None if cat_pick == "(Tüm kategoriler)" else cat_pick

    if st.button("😠 Şikayet temalarını çıkar", type="primary", disabled=not _nlq_c.ollama_up()):
        if not _nlq_c.ollama_up():
            st.error("Ollama çalışmıyor — önce `ollama serve` ile başlatın.")
        else:
            comments = low_score_comments(cat_filter, key)
            if not comments:
                st.warning("Bu kategori için yorum metni bulunan düşük puanlı review yok.")
            else:
                with st.spinner(f"{_nlq_c.INSIGHT_MODEL} {len(comments)} yorumu analiz ediyor..."):
                    themes = _nlq_c.summarize_complaints(comments)
                st.session_state["complaint_result"] = (cat_pick, len(comments), themes, comments)

    if "complaint_result" in st.session_state:
        cat_shown, n_comments, themes, comments = st.session_state["complaint_result"]
        st.success(f"**{cat_shown}** — {n_comments} yorum analiz edildi")
        st.markdown(themes)
        with st.expander(f"📋 Analiz edilen {len(comments)} ham yorum (Portekizce)"):
            st.dataframe(pd.DataFrame({"yorum": comments}), use_container_width=True, height=250)

with tab_explore:
    page_intro("DATA CATALOG", "Veri gezgini",
               "Bronze, Silver ve Gold katmanlarını inceleyin; şema kalitesini ve otomatik görselleştirmeleri tek bağlamda görün.")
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
    page_intro("STREAM OPERATIONS", "Canlı operasyon",
               "Kafka olay akışını ve Spark agregasyonlarını izleyin; servis sağlığı, gelir ve olay hacmini birlikte değerlendirin.")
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
    page_intro("LOCAL AI WORKSPACE", "AI analisti",
               "Türkçe sorunuzu güvenli DuckDB sorgusuna dönüştürün; SQL, sonuç ve yorumu aynı analiz yüzeyinde inceleyin.")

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

with tab_delay:
    page_intro("PREDICTIVE OPERATIONS", "Teslimat riski",
               "Sipariş sinyallerinden gecikme olasılığını değerlendirin ve modelin sınırlarını sonuçla birlikte görün.")
    st.caption(
        "Star schema üzerinde eğitilmiş bir **Lojistik Regresyon** modeli (sklearn), "
        "bir siparişin satıcının verdiği tahmini süreden (`estimated_days`) daha geç "
        "teslim olma olasılığını tahmin eder. Yalnızca sipariş anında zaten bilinen "
        "bilgiler kullanılır (fiyat, kargo, kategori, eyaletler, tahmini gün, tarih) — "
        "gerçek teslimat süresi özellik olarak kullanılmaz, veri sızıntısı yoktur."
    )

    if not delivery_model.MODEL_PATH.exists():
        st.info("Model henüz eğitilmemiş, ilk kullanımda otomatik eğitilecek "
                 "(`.venv/bin/python -m pipeline.train_delivery_model` ile elle de eğitebilirsin).")

    with st.spinner("Model yükleniyor (ilk seferde eğitim ~birkaç saniye sürer)..."):
        model = delivery_model.load_or_train()

    c1, c2, c3 = st.columns(3)
    customer_state = c1.selectbox("Müşteri eyaleti", delivery_model.state_options(),
                                   index=0, key="delay_customer_state")
    seller_state = c2.selectbox("Satıcı eyaleti", delivery_model.state_options(),
                                 index=0, key="delay_seller_state")
    category_en = c3.selectbox("Ürün kategorisi", delivery_model.category_options(),
                                key="delay_category")

    c4, c5, c6 = st.columns(3)
    total_price = c4.number_input("Toplam ürün fiyatı (R$)", min_value=0.0, value=120.0, step=10.0)
    total_freight = c5.number_input("Kargo ücreti (R$)", min_value=0.0, value=20.0, step=5.0)
    n_items = c6.number_input("Ürün adedi", min_value=1, value=1, step=1)

    c7, c8, c9 = st.columns(3)
    estimated_days = c7.slider("Tahmini teslimat süresi (gün)", 1, 60, 15)
    month = c8.slider("Satın alma ayı", 1, 12, 6)
    day_of_week = c9.selectbox(
        "Satın alma günü", list(range(7)), index=2,
        format_func=lambda i: ["Pazartesi", "Salı", "Çarşamba", "Perşembe",
                                "Cuma", "Cumartesi", "Pazar"][i],
    )

    if st.button("🚚 Gecikme olasılığını tahmin et", type="primary", use_container_width=True):
        proba = delivery_model.predict_late_probability(model, {
            "customer_state": customer_state, "seller_state": seller_state,
            "category_en": category_en, "n_items": n_items, "total_price": total_price,
            "total_freight": total_freight, "avg_weight_g": 500.0,
            "estimated_days": estimated_days, "month": month, "day_of_week": day_of_week,
        })
        risk = "Yüksek" if proba >= 0.5 else ("Orta" if proba >= 0.25 else "Düşük")
        color = "🔴" if risk == "Yüksek" else ("🟡" if risk == "Orta" else "🟢")
        m1, m2 = st.columns(2)
        m1.metric("Gecikme olasılığı", f"%{proba * 100:.1f}")
        m2.metric("Risk seviyesi", f"{color} {risk}")
        st.progress(min(proba, 1.0))

    with st.expander("📊 Model performansı ve dürüst sınırlar"):
        st.markdown(
            "- **ROC-AUC ≈ 0.70** — basit, tek modelli bir kurulum için makul ama "
            "mükemmel değil; gerçek lojistik verisi (mesafe, taşıyıcı, hava durumu) "
            "yok, yalnızca star schema'daki alanlar kullanıldı.\n"
            "- Sipariş verisinde geç teslimat oranı **~%7** — dengesiz sınıf dağılımı, "
            "model `class_weight=\"balanced\"` ile eğitildi; bu yüzden \"Yüksek risk\" "
            "eşiği düşük tutuldu (aksi halde model hiç geç sipariş tahmin etmezdi).\n"
            "- Eğitim scripti: `pipeline/train_delivery_model.py` — "
            "`.venv/bin/python -m pipeline.train_delivery_model` ile yeniden eğitilebilir."
        )

with tab_schema:
    page_intro("DATA ARCHITECTURE", "Veri modeli",
               "Kaynak verinin analize hazır fact ve dimension tablolarına nasıl dönüştüğünü katman katman keşfedin.")
    architecture_flow()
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
