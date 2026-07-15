"""Proje sunumunu (PowerPoint) üretir.

Kullanım:
    .venv/bin/python presentation/build_pptx.py

Çıktı: presentation/Olist_BigData_Pipeline_Sunum.pptx
İş soruları/harita görselleri presentation/assets/ altında, gerçek veriyle
(dbt/DuckDB üzerinden) üretilmiş gerçek grafiklerdir -- mockup değildir.
"""
from __future__ import annotations

from pathlib import Path

from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import PP_ALIGN, MSO_ANCHOR
from pptx.util import Inches, Pt, Emu

HERE = Path(__file__).resolve().parent
ASSETS = HERE / "assets"

PURPLE = RGBColor(0x6C, 0x5C, 0xE7)
PURPLE_DARK = RGBColor(0x4A, 0x3D, 0xB8)
TEAL = RGBColor(0x00, 0xB8, 0xA9)
DARK = RGBColor(0x1E, 0x1E, 0x2E)
GRAY = RGBColor(0x6B, 0x6B, 0x80)
LIGHT_BG = RGBColor(0xF4, 0xF5, 0xFB)
WHITE = RGBColor(0xFF, 0xFF, 0xFF)

SLIDE_W = Inches(13.333)
SLIDE_H = Inches(7.5)


def new_prs() -> Presentation:
    prs = Presentation()
    prs.slide_width = SLIDE_W
    prs.slide_height = SLIDE_H
    return prs


def blank_slide(prs):
    return prs.slides.add_slide(prs.slide_layouts[6])


def fill_bg(slide, color=WHITE):
    bg = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, 0, 0, SLIDE_W, SLIDE_H)
    bg.fill.solid()
    bg.fill.fore_color.rgb = color
    bg.line.fill.background()
    bg.shadow.inherit = False
    slide.shapes._spTree.remove(bg._element)
    slide.shapes._spTree.insert(2, bg._element)
    return bg


def add_textbox(slide, left, top, width, height, text, size=18, color=DARK,
                 bold=False, align=PP_ALIGN.LEFT, font="Arial", anchor=None):
    box = slide.shapes.add_textbox(left, top, width, height)
    tf = box.text_frame
    tf.word_wrap = True
    if anchor:
        tf.vertical_anchor = anchor
    p = tf.paragraphs[0]
    p.alignment = align
    run = p.add_run()
    run.text = text
    run.font.size = Pt(size)
    run.font.bold = bold
    run.font.color.rgb = color
    run.font.name = font
    return box


def add_bullets(slide, left, top, width, height, items, size=17, color=DARK,
                 bullet_color=PURPLE, spacing=10):
    box = slide.shapes.add_textbox(left, top, width, height)
    tf = box.text_frame
    tf.word_wrap = True
    for i, item in enumerate(items):
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        p.space_after = Pt(spacing)
        r1 = p.add_run()
        r1.text = "●  "
        r1.font.size = Pt(size)
        r1.font.color.rgb = bullet_color
        r1.font.bold = True
        r2 = p.add_run()
        r2.text = item
        r2.font.size = Pt(size)
        r2.font.color.rgb = color
        r2.font.name = "Arial"
    return box


def header_bar(slide, title, kicker=None):
    bar = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, 0, 0, SLIDE_W, Inches(1.15))
    bar.fill.solid()
    bar.fill.fore_color.rgb = PURPLE
    bar.line.fill.background()
    bar.shadow.inherit = False
    if kicker:
        add_textbox(slide, Inches(0.6), Inches(0.08), Inches(10), Inches(0.3),
                    kicker.upper(), size=12, color=RGBColor(0xE0, 0xDB, 0xFF), bold=True)
    add_textbox(slide, Inches(0.6), Inches(0.35 if kicker else 0.28), Inches(11.5), Inches(0.7),
                title, size=28, color=WHITE, bold=True)
    return bar


def footer(slide, page_no):
    add_textbox(slide, Inches(0.6), Inches(7.12), Inches(6), Inches(0.3),
                "Olist Big Data Pipeline", size=10, color=GRAY)
    add_textbox(slide, Inches(12.2), Inches(7.12), Inches(0.7), Inches(0.3),
                str(page_no), size=10, color=GRAY, align=PP_ALIGN.RIGHT)


def box_shape(slide, left, top, width, height, text, fill=PURPLE, text_color=WHITE,
              size=13, subtitle=None, sub_size=10):
    shape = slide.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, left, top, width, height)
    shape.fill.solid()
    shape.fill.fore_color.rgb = fill
    shape.line.color.rgb = fill
    shape.shadow.inherit = False
    tf = shape.text_frame
    tf.word_wrap = True
    tf.vertical_anchor = MSO_ANCHOR.MIDDLE
    p = tf.paragraphs[0]
    p.alignment = PP_ALIGN.CENTER
    r = p.add_run()
    r.text = text
    r.font.size = Pt(size)
    r.font.bold = True
    r.font.color.rgb = text_color
    if subtitle:
        p2 = tf.add_paragraph()
        p2.alignment = PP_ALIGN.CENTER
        r2 = p2.add_run()
        r2.text = subtitle
        r2.font.size = Pt(sub_size)
        r2.font.color.rgb = text_color
    return shape


def arrow_right(slide, left, top, width=Inches(0.45), height=Inches(0.35), color=GRAY):
    shape = slide.shapes.add_shape(MSO_SHAPE.RIGHT_ARROW, left, top, width, height)
    shape.fill.solid()
    shape.fill.fore_color.rgb = color
    shape.line.fill.background()
    shape.shadow.inherit = False
    return shape


def arrow_down(slide, left, top, width=Inches(0.35), height=Inches(0.4), color=GRAY):
    shape = slide.shapes.add_shape(MSO_SHAPE.DOWN_ARROW, left, top, width, height)
    shape.fill.solid()
    shape.fill.fore_color.rgb = color
    shape.line.fill.background()
    shape.shadow.inherit = False
    return shape


# --------------------------------------------------------------------------- #
def slide_title(prs):
    s = blank_slide(prs)
    fill_bg(s, DARK)
    accent = s.shapes.add_shape(MSO_SHAPE.RECTANGLE, 0, Inches(4.55), SLIDE_W, Inches(0.06))
    accent.fill.solid(); accent.fill.fore_color.rgb = PURPLE; accent.line.fill.background()
    accent.shadow.inherit = False

    add_textbox(s, Inches(0.9), Inches(2.3), Inches(11.5), Inches(0.5),
                "HUAWEI BIG DATA PROJESİ", size=16, color=TEAL, bold=True)
    add_textbox(s, Inches(0.9), Inches(2.8), Inches(11.5), Inches(1.4),
                "Olist Big Data Pipeline", size=48, color=WHITE, bold=True)
    add_textbox(s, Inches(0.9), Inches(3.75), Inches(11.5), Inches(0.7),
                "Ham e-ticaret verisinden uçtan uca analitik platforma:",
                size=18, color=RGBColor(0xC9, 0xC6, 0xE8))
    add_textbox(s, Inches(0.9), Inches(4.85), Inches(11.5), Inches(0.6),
                "Spark  ·  MinIO  ·  dbt  ·  Airflow  ·  Superset  ·  Kafka  ·  Streamlit  ·  Lokal LLM  ·  ML",
                size=15, color=RGBColor(0xA9, 0xA4, 0xD6))
    return s


def slide_dataset(prs, n=2):
    s = blank_slide(prs); fill_bg(s)
    header_bar(s, "Veri Seti ve Problem", "Bağlam")
    add_textbox(s, Inches(0.6), Inches(1.5), Inches(6.3), Inches(1.6),
                "Olist Brazilian E-Commerce", size=20, bold=True, color=PURPLE)
    add_bullets(s, Inches(0.6), Inches(2.1), Inches(6.3), Inches(4.5), [
        "2016–2018 arası ~100.000 gerçek sipariş",
        "9 ham CSV tablosu, toplam ~1,45 milyon satır",
        "Sipariş, ürün, müşteri, satıcı, ödeme, review, coğrafi konum",
        "Amaç: dağınık ham veriyi, iş sorularına hızlı cevap veren "
        "bir analitik platforma dönüştürmek",
    ], size=16)

    headers = ["Tablo", "Satır"]
    rows = [
        ("orders", "99.441"), ("order_items", "112.650"), ("payments", "103.886"),
        ("reviews", "99.224 → 98.410"), ("customers", "99.441"), ("sellers", "3.095"),
        ("products", "32.951"), ("geolocation", "1.000.163 → 19.015"),
    ]
    tbl_left, tbl_top, tbl_w, tbl_h = Inches(7.2), Inches(1.5), Inches(5.5), Inches(4.9)
    table_shape = s.shapes.add_table(len(rows) + 1, 2, tbl_left, tbl_top, tbl_w, tbl_h)
    table = table_shape.table
    table.columns[0].width = Inches(3.2)
    table.columns[1].width = Inches(2.3)
    for j, h in enumerate(headers):
        cell = table.cell(0, j)
        cell.text = h
        cell.fill.solid(); cell.fill.fore_color.rgb = PURPLE
        run = cell.text_frame.paragraphs[0].runs[0]
        run.font.bold = True; run.font.color.rgb = WHITE; run.font.size = Pt(14)
    for i, (name, val) in enumerate(rows, start=1):
        c0, c1 = table.cell(i, 0), table.cell(i, 1)
        c0.text, c1.text = name, val
        for c in (c0, c1):
            c.fill.solid(); c.fill.fore_color.rgb = LIGHT_BG if i % 2 else WHITE
            r = c.text_frame.paragraphs[0].runs[0]
            r.font.size = Pt(13); r.font.color.rgb = DARK
    footer(s, n)
    return s


def slide_phases(prs, n=3):
    s = blank_slide(prs); fill_bg(s)
    header_bar(s, "Proje Kapsamı — 3 Faz", "Ödev Yapısı")
    phases = [
        ("FAZ 1", "Ingest & Visualize", [
            "9 CSV → Apache Spark → Parquet",
            "HDFS veya MinIO'ya yazım",
            "Superset ile basit grafikler",
        ], PURPLE),
        ("FAZ 2", "Building Data Pipeline", [
            "Veri temizliği + de-duplication",
            "ETL/ELT kararı + dbt gerekçesi",
            "Star schema: 7 iş sorusuna cevap",
        ], TEAL),
        ("FAZ 3", "Re-Construct The Pipeline", [
            "Apache Airflow orkestrasyonu",
            "Star schema → dbt projesi",
            "Medallion mimarisi (Bronze/Silver/Gold)",
        ], PURPLE_DARK),
    ]
    col_w = Inches(3.9); gap = Inches(0.35); left0 = Inches(0.6); top = Inches(1.7)
    for i, (tag, title, bullets, color) in enumerate(phases):
        left = left0 + i * (col_w + gap)
        card = s.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, left, top, col_w, Inches(4.9))
        card.fill.solid(); card.fill.fore_color.rgb = LIGHT_BG
        card.line.color.rgb = color; card.line.width = Pt(1.5)
        card.shadow.inherit = False
        tag_box = s.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, left + Inches(0.25),
                                      top + Inches(0.25), Inches(1.1), Inches(0.45))
        tag_box.fill.solid(); tag_box.fill.fore_color.rgb = color; tag_box.line.fill.background()
        tag_box.shadow.inherit = False
        tf = tag_box.text_frame; tf.vertical_anchor = MSO_ANCHOR.MIDDLE
        p = tf.paragraphs[0]; p.alignment = PP_ALIGN.CENTER
        r = p.add_run(); r.text = tag; r.font.bold = True; r.font.size = Pt(13); r.font.color.rgb = WHITE
        add_textbox(s, left + Inches(0.25), top + Inches(0.85), col_w - Inches(0.5), Inches(0.8),
                    title, size=18, bold=True, color=DARK)
        add_bullets(s, left + Inches(0.25), top + Inches(1.7), col_w - Inches(0.5), Inches(3.0),
                    bullets, size=13, spacing=10)
    footer(s, n)
    return s


def slide_architecture(prs, n=4):
    s = blank_slide(prs); fill_bg(s)
    header_bar(s, "Uçtan Uca Mimari", "Genel Bakış")
    top = Inches(2.0); h = Inches(1.15); w = Inches(1.9); gap = Inches(0.55)
    labels = [
        ("Olist\nCSV (9 tablo)", GRAY),
        ("Apache\nSpark", PURPLE),
        ("MinIO\n(Bronze)", TEAL),
        ("dbt +\nDuckDB", PURPLE),
        ("Superset /\nStreamlit / Airflow", PURPLE_DARK),
    ]
    total_w = len(labels) * w + (len(labels) - 1) * gap
    left0 = (SLIDE_W - total_w) / 2
    for i, (text, color) in enumerate(labels):
        left = left0 + i * (w + gap)
        box_shape(s, left, top, w, h, text, fill=color, size=13)
        if i < len(labels) - 1:
            arrow_right(s, left + w + Emu(20000), top + h / 2 - Inches(0.17))
    add_textbox(s, Inches(1.0), Inches(3.7), Inches(11.3), Inches(0.5),
                "Bronze: Spark ile 1:1 Parquet kopyası  →  Silver/Gold/Business: dbt ile DuckDB üzerinde inşa edilir",
                size=15, color=GRAY, align=PP_ALIGN.CENTER)
    add_bullets(s, Inches(1.4), Inches(4.5), Inches(10.5), Inches(2.2), [
        "MinIO, HDFS'e eşdeğer bir alternatif olarak seçildi (8 GB RAM'de çok daha hafif)",
        "dbt, Spark'ın yazdığı Bronze Parquet'i doğrudan okuyup Silver/Gold/Business katmanlarını üretir",
        "Superset ve Streamlit, aynı DuckDB ambarını (warehouse.duckdb) paralel sorgular",
        "Airflow, tüm zinciri (ingest → dbt run → dbt test → dashboard yenileme) otomatikleştirir",
    ], size=15, spacing=12)
    footer(s, n)
    return s


def slide_medallion(prs, n=5):
    s = blank_slide(prs); fill_bg(s)
    header_bar(s, "Medallion Mimarisi", "Faz 3 — Re-Construct")
    layers = [
        ("BRONZE", "Ham CSV'nin birebir Parquet kopyası. Hiçbir iş kuralı yok — "
                   "bir hata olursa kaynağa dönmeden buradan yeniden başlanır.", GRAY),
        ("SILVER", "De-duplication + tip düzeltme + eksik veri kuralları "
                   "(9 dbt staging modeli).", TEAL),
        ("GOLD", "Star schema: 5 dimension + 4 fact tablosu "
                 "(9 dbt marts modeli).", PURPLE),
        ("BUSINESS", "7 iş sorusunun hazır cevabı — Superset/Streamlit'in "
                     "doğrudan bağlandığı son katman.", PURPLE_DARK),
    ]
    top = Inches(1.6); h = Inches(1.15); w = Inches(10.5)
    left = (SLIDE_W - w) / 2
    for i, (name, desc, color) in enumerate(layers):
        y = top + i * (h + Inches(0.25))
        row = s.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, left, y, w, h)
        row.fill.solid(); row.fill.fore_color.rgb = LIGHT_BG
        row.line.color.rgb = color; row.line.width = Pt(1.25)
        row.shadow.inherit = False
        tag = s.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, left + Inches(0.2),
                                  y + Inches(0.2), Inches(1.7), h - Inches(0.4))
        tag.fill.solid(); tag.fill.fore_color.rgb = color; tag.line.fill.background()
        tag.shadow.inherit = False
        tf = tag.text_frame; tf.vertical_anchor = MSO_ANCHOR.MIDDLE
        p = tf.paragraphs[0]; p.alignment = PP_ALIGN.CENTER
        r = p.add_run(); r.text = name; r.font.bold = True; r.font.size = Pt(15); r.font.color.rgb = WHITE
        add_textbox(s, left + Inches(2.1), y + Inches(0.12), w - Inches(2.4), h - Inches(0.24),
                    desc, size=13.5, color=DARK, anchor=MSO_ANCHOR.MIDDLE)
        if i < len(layers) - 1:
            arrow_down(s, left + w / 2 - Inches(0.17), y + h + Emu(20000))
    footer(s, n)
    return s


def slide_star_schema(prs, n=6):
    s = blank_slide(prs); fill_bg(s)
    header_bar(s, "Star Schema — İş Sorusu Eşleme Tablosu", "Faz 2")
    rows = [
        ("Aylık gelir", "fact_order_items", "dim_date"),
        ("Kategori bazlı gelir", "fact_order_items", "dim_product"),
        ("En iyi satıcılar", "fact_order_items", "dim_seller"),
        ("Eyalet bazlı satış", "fact_order_items", "dim_customer"),
        ("Eyalet bazlı teslimat süresi", "fact_orders", "dim_customer"),
        ("Ödeme yöntemi trendleri", "fact_payments", "dim_date"),
        ("Kategori bazlı review skoru", "fact_reviews (+bridge)", "dim_product"),
    ]
    headers = ["İş Sorusu", "Fact Table", "Dimension"]
    tbl_left, tbl_top = Inches(1.0), Inches(1.6)
    tbl_w, tbl_h = Inches(11.3), Inches(4.6)
    table_shape = s.shapes.add_table(len(rows) + 1, 3, tbl_left, tbl_top, tbl_w, tbl_h)
    table = table_shape.table
    table.columns[0].width = Inches(5.3)
    table.columns[1].width = Inches(3.3)
    table.columns[2].width = Inches(2.7)
    for j, h in enumerate(headers):
        cell = table.cell(0, j); cell.text = h
        cell.fill.solid(); cell.fill.fore_color.rgb = PURPLE
        run = cell.text_frame.paragraphs[0].runs[0]
        run.font.bold = True; run.font.color.rgb = WHITE; run.font.size = Pt(15)
    for i, (q, f, d) in enumerate(rows, start=1):
        vals = (q, f, d)
        for j, v in enumerate(vals):
            c = table.cell(i, j); c.text = v
            c.fill.solid(); c.fill.fore_color.rgb = LIGHT_BG if i % 2 else WHITE
            r = c.text_frame.paragraphs[0].runs[0]
            r.font.size = Pt(13.5); r.font.color.rgb = DARK
    add_textbox(s, Inches(1.0), Inches(6.4), Inches(11.3), Inches(0.5),
                "5 dimension (date, customer, seller, product, geo)  ·  4 fact "
                "(order_items, orders, payments, reviews)", size=13, color=GRAY)
    footer(s, n)
    return s


def slide_tech_stack(prs, n=7):
    s = blank_slide(prs); fill_bg(s)
    header_bar(s, "Teknoloji Yığını", "Kullanılan Araçlar")
    groups = [
        ("Ingest & Depolama", ["Apache Spark", "MinIO (S3-compatible)", "Apache Kafka"]),
        ("Dönüşüm & Ambar", ["dbt (dbt-duckdb)", "DuckDB", "Apache Airflow"]),
        ("Görselleştirme", ["Apache Superset", "Streamlit", "Plotly"]),
        ("Zeka & Otomasyon", ["Ollama (lokal LLM)", "scikit-learn", "GitHub Actions CI",
                              "FastAPI + Docker"]),
    ]
    col_w = Inches(2.85); gap = Inches(0.25); top = Inches(1.7); left0 = Inches(0.6)
    card_h = Inches(4.9)
    for i, (title, items) in enumerate(groups):
        left = left0 + i * (col_w + gap)
        card = s.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, left, top, col_w, card_h)
        card.fill.solid(); card.fill.fore_color.rgb = PURPLE if i % 2 == 0 else PURPLE_DARK
        card.line.fill.background(); card.shadow.inherit = False
        add_textbox(s, left + Inches(0.2), top + Inches(0.25), col_w - Inches(0.4), Inches(0.6),
                    title, size=15, bold=True, color=WHITE)
        items_top = Inches(1.0)
        items_avail = card_h - items_top - Inches(0.2)
        step = int(items_avail / max(len(items), 1))
        yy = top + items_top
        for it in items:
            add_textbox(s, left + Inches(0.2), yy, col_w - Inches(0.4), Inches(0.7),
                        it, size=14, color=WHITE)
            yy += step
    footer(s, n)
    return s


def slide_dbt_testing(prs, n=8):
    s = blank_slide(prs); fill_bg(s)
    header_bar(s, "dbt + Test Titizliği", "Mühendislik Kalitesi")
    metrics = [("25", "dbt modeli"), ("37", "dbt testi"), ("9", "pytest testi"), ("2", "CI job (her push)")]
    col_w = Inches(2.7); gap = Inches(0.25); top = Inches(1.55); left0 = Inches(0.9)
    for i, (num, label) in enumerate(metrics):
        left = left0 + i * (col_w + gap)
        box_shape(s, left, top, col_w, Inches(1.5), num, fill=PURPLE, size=32, subtitle=label, sub_size=14)
    add_bullets(s, Inches(0.9), Inches(3.5), Inches(11.0), Inches(3.2), [
        "9 staging (silver) + 9 marts (gold) + 7 business modeli — hepsi dbt lineage grafiğinde izlenebilir",
        "unique / not_null / relationships testleri her dbt run sonrası otomatik doğrulanır",
        "pytest: silver/gold SQL dönüşümleri + ML pipeline'ı, gerçek veriye ihtiyaç duymadan sentetik "
        "tablolarla test edilir",
        "GitHub Actions CI: her push/PR'da hem pytest hem dbt test (sentetik bronze fixture'larla) "
        "otomatik çalışır",
    ], size=16, spacing=14)
    footer(s, n)
    return s


def slide_airflow(prs, n=9):
    s = blank_slide(prs); fill_bg(s)
    header_bar(s, "Apache Airflow Orkestrasyonu", "Faz 3")
    top = Inches(2.2); h = Inches(1.25); w = Inches(2.55); gap = Inches(0.5)
    tasks = [
        ("ingest_bronze", "BashOperator\n(Spark)"),
        ("dbt_run", "BashOperator\n(25 model)"),
        ("dbt_test", "BashOperator\n(37 test)"),
        ("refresh_dashboards", "PythonOperator\n(best-effort)"),
    ]
    total_w = len(tasks) * w + (len(tasks) - 1) * gap
    left0 = (SLIDE_W - total_w) / 2
    for i, (name, sub) in enumerate(tasks):
        left = left0 + i * (w + gap)
        box_shape(s, left, top, w, h, name, fill=PURPLE if i % 2 == 0 else TEAL,
                  size=15, subtitle=sub, sub_size=11)
        if i < len(tasks) - 1:
            arrow_right(s, left + w + Emu(30000), top + h / 2 - Inches(0.17))
    add_bullets(s, Inches(1.2), Inches(4.0), Inches(10.9), Inches(2.8), [
        "airflow dags test ile scheduler'sız uçtan uca doğrulandı (4/4 SUCCESS)",
        "dbt_run ve dbt_test ayrı görevler: build hatası ile veri kalite hatası farklı anlam taşır",
        "Her görev için retries=1, execution_timeout=10dk — tek-node lokal demo için bilinçli sınır",
        "Her araç (Spark/dbt/Airflow) kendi izole venv'inde çalışır (Python sürüm çakışmaları nedeniyle)",
    ], size=15, spacing=12)
    footer(s, n)
    return s


def slide_api(prs, n=10):
    s = blank_slide(prs); fill_bg(s)
    header_bar(s, "FastAPI Mikroservisi", "Üretim Mühendisliği")

    # Tek model kaynağı, iki istemci -- küçük diyagram
    top = Inches(1.55); h = Inches(0.85)
    left_w = Inches(3.0)
    streamlit_left = Inches(1.6); api_left = Inches(8.7)
    box_shape(s, streamlit_left, top, left_w, h, "Streamlit\n(Teslimat Tahmini sekmesi)", fill=PURPLE, size=13)
    box_shape(s, api_left, top, left_w, h, "FastAPI\n(/predict, /health, /options)", fill=TEAL, size=13)
    model_top = top + h + Inches(0.55)
    model_w = Inches(4.6)
    model_left = (SLIDE_W - model_w) / 2
    box_shape(s, model_left, model_top, model_w, Inches(0.7),
              "delivery_delay_model.joblib", fill=PURPLE_DARK, size=13,
              subtitle="tek model kaynağı, iki bağımsız istemci", sub_size=10)
    arrow_down(s, streamlit_left + left_w / 2 - Inches(0.17), top + h + Emu(30000))
    arrow_down(s, api_left + left_w / 2 - Inches(0.17), top + h + Emu(30000))

    # Endpoint tablosu
    tbl_top = model_top + Inches(1.1)
    rows = [
        ("GET /health", "Model yüklü mü, model dosya yolu"),
        ("GET /options", "Geçerli eyalet / kategori listesi (27 / 74)"),
        ("POST /predict", "Pydantic ile doğrulanmış istek → gecikme olasılığı + risk seviyesi"),
    ]
    tbl_left, tbl_w = Inches(1.4), Inches(10.5)
    table_shape = s.shapes.add_table(len(rows) + 1, 2, tbl_left, tbl_top, tbl_w, Inches(1.7))
    table = table_shape.table
    table.columns[0].width = Inches(2.6)
    table.columns[1].width = Inches(7.9)
    headers = ["Endpoint", "Açıklama"]
    for j, hd in enumerate(headers):
        cell = table.cell(0, j); cell.text = hd
        cell.fill.solid(); cell.fill.fore_color.rgb = PURPLE
        run = cell.text_frame.paragraphs[0].runs[0]
        run.font.bold = True; run.font.color.rgb = WHITE; run.font.size = Pt(13)
    for i, (ep, desc) in enumerate(rows, start=1):
        c0, c1 = table.cell(i, 0), table.cell(i, 1)
        c0.text, c1.text = ep, desc
        for c in (c0, c1):
            c.fill.solid(); c.fill.fore_color.rgb = LIGHT_BG if i % 2 else WHITE
            r = c.text_frame.paragraphs[0].runs[0]
            r.font.size = Pt(12.5); r.font.color.rgb = DARK
        c0.text_frame.paragraphs[0].runs[0].font.bold = True

    # Gerçek doğrulanmış örnek (kod kartı)
    code_top = tbl_top + Inches(1.9)
    code_card = s.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, tbl_left, code_top, tbl_w, Inches(1.55))
    code_card.fill.solid(); code_card.fill.fore_color.rgb = DARK
    code_card.line.fill.background(); code_card.shadow.inherit = False
    add_textbox(s, tbl_left + Inches(0.25), code_top + Inches(0.12), tbl_w - Inches(0.5), Inches(0.35),
                "✓ Docker container'da doğrulandı (docker-compose-api.yml, HEALTHCHECK ile):",
                size=11, color=TEAL, bold=True)
    add_textbox(s, tbl_left + Inches(0.25), code_top + Inches(0.5), tbl_w - Inches(0.5), Inches(1.0),
                'curl -X POST /predict  {"customer_state":"RR","seller_state":"SP", ...}\n'
                '→  {"late_probability":0.9689,"risk_level":"Yüksek","model_version":"..."}',
                size=12.5, color=RGBColor(0xE5, 0xE5, 0xF0), font="Courier New")
    footer(s, n)
    return s


def slide_image_pair(prs, n, title, kicker, img1, cap1, img2, cap2):
    s = blank_slide(prs); fill_bg(s)
    header_bar(s, title, kicker)
    img_top = Inches(1.5); img_w = Inches(5.7)
    for i, (img, cap) in enumerate([(img1, cap1), (img2, cap2)]):
        left = Inches(0.6) + i * (img_w + Inches(0.35))
        pic = s.shapes.add_picture(str(ASSETS / img), left, img_top, width=img_w)
        add_textbox(s, left, img_top + pic.height + Inches(0.1), img_w, Inches(0.5),
                    cap, size=14, color=GRAY, align=PP_ALIGN.CENTER, bold=True)
    footer(s, n)
    return s


def slide_extra_features(prs, n=12):
    s = blank_slide(prs); fill_bg(s)
    header_bar(s, "Ek Özellikler", "Otonom Arayüz")
    cols = [
        ("🔴 Gerçek Zamanlı Akış", [
            "Kafka + Spark Structured Streaming",
            "Tarihsel siparişler canlı replay edilir",
            "30 sn'lik pencerelerde canlı agregasyon",
        ], PURPLE),
        ("🤖 Yerel LLM", [
            "Doğal dilden SQL üretimi (Ollama)",
            "Sorgu sonucuna otomatik içgörü",
            "Düşük puanlı yorumlardan şikayet teması çıkarımı",
        ], TEAL),
        ("🚚 ML Teslimat Tahmini", [
            "Lojistik Regresyon, ROC-AUC 0.70",
            "Veri sızıntısı yok (yalnızca sipariş-anı bilgisi)",
            "RR (Amazon) %97 vs SP→SP %50 gecikme riski",
            "Aynı model FastAPI ile de servis ediliyor →",
        ], PURPLE_DARK),
    ]
    col_w = Inches(3.9); gap = Inches(0.35); left0 = Inches(0.6); top = Inches(1.7)
    for i, (title, bullets, color) in enumerate(cols):
        left = left0 + i * (col_w + gap)
        card = s.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, left, top, col_w, Inches(4.9))
        card.fill.solid(); card.fill.fore_color.rgb = LIGHT_BG
        card.line.color.rgb = color; card.line.width = Pt(1.5)
        card.shadow.inherit = False
        add_textbox(s, left + Inches(0.25), top + Inches(0.3), col_w - Inches(0.5), Inches(0.8),
                    title, size=16, bold=True, color=color)
        add_bullets(s, left + Inches(0.25), top + Inches(1.2), col_w - Inches(0.5), Inches(3.4),
                    bullets, size=13.5, spacing=14)
    footer(s, n)
    return s


def slide_challenges(prs, n=13):
    s = blank_slide(prs); fill_bg(s)
    header_bar(s, "Mühendislik Zorlukları ve Çözümleri", "Şeffaflık")
    rows = [
        ("Python sürüm çakışması", "dbt-core Python 3.14'ü desteklemiyor",
         "Her araç için ayrı venv (.venv / .venv-dbt / .venv-airflow)"),
        ("Taşınabilirlik", "Mutlak yol CI'da ve başka makinede kırılıyordu",
         "Göreceli varsayılan yol + dbt --vars override"),
        ("DuckDB tek-yazar kilidi", "Superset ile dbt run aynı anda çakışabiliyor",
         "access_mode=read_only bağlantı parametresi"),
        ("Spark + MinIO jar uyumu", "hadoop-aws sürümü Spark'ın Hadoop istemcisiyle çakıştı",
         "hadoop-aws:3.4.2 açıkça sabitlendi"),
    ]
    top = Inches(1.6); h = Inches(1.15); w = Inches(11.6); left = (SLIDE_W - w) / 2
    for i, (problem, detail, solution) in enumerate(rows):
        y = top + i * (h + Inches(0.2))
        card = s.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, left, y, w, h)
        card.fill.solid(); card.fill.fore_color.rgb = LIGHT_BG
        card.line.color.rgb = PURPLE; card.line.width = Pt(1)
        card.shadow.inherit = False
        add_textbox(s, left + Inches(0.25), y + Inches(0.1), Inches(3.0), Inches(0.9),
                    problem, size=14, bold=True, color=PURPLE, anchor=MSO_ANCHOR.MIDDLE)
        add_textbox(s, left + Inches(3.4), y + Inches(0.1), Inches(3.9), Inches(0.9),
                    detail, size=12, color=GRAY, anchor=MSO_ANCHOR.MIDDLE)
        add_textbox(s, left + Inches(7.4), y + Inches(0.1), Inches(4.0), Inches(0.9),
                    "✓ " + solution, size=12.5, color=DARK, bold=True, anchor=MSO_ANCHOR.MIDDLE)
    footer(s, n)
    return s


def slide_results(prs, n=14):
    s = blank_slide(prs); fill_bg(s, DARK)
    add_textbox(s, Inches(0.6), Inches(0.5), Inches(11), Inches(0.8),
                "Rakamlarla Özet", size=30, bold=True, color=WHITE)
    metrics = [
        ("1,45M", "ham satır (9 tablo)"), ("25", "dbt modeli"), ("37", "dbt testi"),
        ("9", "pytest testi"), ("54 MB", "MinIO'ya yazılan"), ("5", "Superset grafiği"),
        ("0.70", "ML ROC-AUC"), ("4", "belgeli mühendislik zorluğu"), ("3", "REST API endpoint (FastAPI)"),
    ]
    n_cols = 3
    col_w = Inches(3.9); row_h = Inches(1.7); gap = Inches(0.25)
    total_w = n_cols * col_w + (n_cols - 1) * gap
    left0 = (SLIDE_W - total_w) / 2
    top0 = Inches(1.8)
    for i, (num, label) in enumerate(metrics):
        col = i % n_cols; row = i // n_cols
        left = left0 + col * (col_w + gap)
        top = top0 + row * (row_h + Inches(0.3))
        card = s.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, left, top, col_w, row_h)
        card.fill.solid(); card.fill.fore_color.rgb = RGBColor(0x2A, 0x2A, 0x40)
        card.line.color.rgb = PURPLE; card.line.width = Pt(1)
        card.shadow.inherit = False
        tf = card.text_frame; tf.vertical_anchor = MSO_ANCHOR.MIDDLE
        p = tf.paragraphs[0]; p.alignment = PP_ALIGN.CENTER
        r = p.add_run(); r.text = num; r.font.size = Pt(30); r.font.bold = True; r.font.color.rgb = TEAL
        p2 = tf.add_paragraph(); p2.alignment = PP_ALIGN.CENTER
        r2 = p2.add_run(); r2.text = label; r2.font.size = Pt(12); r2.font.color.rgb = RGBColor(0xC9, 0xC6, 0xE8)
    footer_txt = add_textbox(s, Inches(0.6), Inches(7.1), Inches(11), Inches(0.3),
                              "Olist Big Data Pipeline", size=10, color=GRAY)
    return s


def slide_thanks(prs):
    s = blank_slide(prs); fill_bg(s, PURPLE)
    add_textbox(s, Inches(0.9), Inches(2.9), Inches(11.5), Inches(1.2),
                "Teşekkürler", size=44, bold=True, color=WHITE)
    add_textbox(s, Inches(0.9), Inches(3.9), Inches(11.5), Inches(0.6),
                "Sorular?", size=20, color=RGBColor(0xE0, 0xDB, 0xFF))
    add_textbox(s, Inches(0.9), Inches(5.4), Inches(11.5), Inches(0.5),
                "github.com/Vedat-ayaz/BigData-Pipeline-Project", size=14, color=RGBColor(0xC9, 0xC6, 0xE8))
    return s


def main():
    prs = new_prs()
    slide_title(prs)
    slide_dataset(prs, 2)
    slide_phases(prs, 3)
    slide_architecture(prs, 4)
    slide_medallion(prs, 5)
    slide_star_schema(prs, 6)
    slide_tech_stack(prs, 7)
    slide_dbt_testing(prs, 8)
    slide_airflow(prs, 9)
    slide_api(prs, 10)
    slide_image_pair(prs, 11, "İş Soruları — Gerçek Veriyle Grafikler", "Faz 2 / Superset",
                      "q1_monthly_revenue.png", "Aylık Gelir",
                      "q2_revenue_by_category.png", "Kategori Bazlı Gelir")
    slide_image_pair(prs, 12, "Brezilya Choropleth Haritaları", "Coğrafi Görselleştirme",
                      "map_revenue_by_state.png", "Eyalet Bazlı Gelir",
                      "map_delivery_time_by_state.png", "Eyalet Bazlı Ort. Teslimat Süresi")
    slide_extra_features(prs, 13)
    slide_challenges(prs, 14)
    slide_results(prs, 15)
    slide_thanks(prs)

    out = HERE / "Olist_BigData_Pipeline_Sunum.pptx"
    prs.save(str(out))
    print(f"Kaydedildi: {out} ({len(prs.slides)} slayt)")


if __name__ == "__main__":
    main()
