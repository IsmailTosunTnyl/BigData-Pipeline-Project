"""Doğal dil -> SQL: lokal LLM (Ollama) ile star schema üzerinde akıllı sorgu.

Kullanıcının Türkçe/İngilizce sorusunu DuckDB SQL'ine çevirir, yalnızca
okuma (SELECT/WITH) sorgularına izin verir ve grafik önerisini de modelden alır.
Tamamen lokal çalışır — dışarıya veri gitmez, API anahtarı gerekmez.

Model: OLLAMA_MODEL ortam değişkeniyle değiştirilebilir (varsayılan qwen2.5-coder:3b).
"""
from __future__ import annotations

import json
import os
import re
import sys
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from pipeline.transform import connect

OLLAMA_URL = os.environ.get("OLLAMA_URL", "http://localhost:11434")
MODEL = os.environ.get("OLLAMA_MODEL", "qwen2.5-coder:3b")          # SQL üretimi (kod modeli)
INSIGHT_MODEL = os.environ.get("OLLAMA_INSIGHT_MODEL", "qwen2.5:3b")  # Türkçe yorum (genel model)

RESPONSE_SCHEMA = {
    "type": "object",
    "properties": {
        "sql": {
            "type": "string",
            "description": "DuckDB lehçesinde tek bir SELECT (veya WITH...SELECT) sorgusu",
        },
        "chart": {
            "type": "object",
            "properties": {
                "type": {"type": "string", "enum": ["line", "bar", "area", "scatter", "pie", "none"]},
                "x": {"type": "string"},
                "y": {"type": "string"},
            },
            "required": ["type", "x", "y"],
        },
        "explanation": {
            "type": "string",
            "description": "Sorgunun ne yaptığının 1-2 cümlelik Türkçe açıklaması",
        },
    },
    "required": ["sql", "chart", "explanation"],
}

FORBIDDEN = re.compile(
    r"\b(insert|update|delete|create|drop|alter|attach|copy|export|install|load|pragma|call|set|vacuum)\b",
    re.IGNORECASE,
)


def ollama_up(timeout: float = 5) -> bool:
    try:
        with urllib.request.urlopen(f"{OLLAMA_URL}/api/tags", timeout=timeout):
            return True
    except OSError:
        return False


def build_schema_doc() -> str:
    """Modelin göreceği şema özetini üretir (tablo + kolon/tip listesi)."""
    con = connect()
    lines = []
    tables = [
        r[0]
        for r in con.execute(
            "SELECT view_name FROM duckdb_views() "
            "WHERE view_name LIKE 'gold_%' OR view_name LIKE 'silver_%' ORDER BY 1"
        ).fetchall()
    ]
    for t in tables:
        cols = con.execute(f"DESCRIBE {t}").fetchall()
        col_str = ", ".join(f"{c[0]} {c[1]}" for c in cols)
        n = con.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
        lines.append(f"- {t} ({n:,} satır): {col_str}")
    con.close()
    return "\n".join(lines)


SYSTEM = """Sen Olist Brezilya e-ticaret veri ambarı için bir SQL analistisin.
Kullanıcının sorusunu DuckDB lehçesinde TEK bir salt-okunur sorguya çevir ve
şu alanlarla JSON döndür: sql, chart (type/x/y), explanation.

Kurallar:
- Yalnızca SELECT veya WITH ile başlayan sorgu üret; DDL/DML asla üretme.
- Star schema kullan: gold_fact_* tabloları ölçüm, gold_dim_* tabloları boyut içerir.
- gold_dim_date'e purchase_date_key = date_key ile join edilir; year_month kolonu 'YYYY-MM'.
- İptal edilen siparişleri gelir hesaplarında hariç tut:
  order_status NOT IN ('canceled','unavailable').
- Anlamlı kolon takma adları (AS ...) kullan, mantıklı ORDER BY ve gerekiyorsa LIMIT ekle.
- Grafik: zaman serisi -> line/area, kategorik karşılaştırma -> bar, oran -> pie,
  ilişki -> scatter; uygun grafik yoksa none. chart.x ve chart.y, SQL çıktısındaki
  kolon adlarından olmalı.
- explanation Türkçe olsun.
- Tablo takma adı olarak T1/T2 değil anlamlı kısaltmalar kullan (f, p, c, d gibi) ve
  her kolonu doğru tablonun takma adıyla nitele.
- Yıl/ay filtresi için strftime KULLANMA; gold_dim_date'in hazır kolonlarını kullan:
  d.year (INTEGER, ör. d.year = 2018), d.month (INTEGER), d.year_month (VARCHAR 'YYYY-MM').

Örnekler (bu join kalıplarını aynen kullan):

Soru: Aylık gelir nedir?
SQL: SELECT d.year_month, SUM(f.gross_revenue) AS revenue
     FROM gold_fact_order_items f
     JOIN gold_dim_date d ON f.purchase_date_key = d.date_key
     WHERE f.order_status NOT IN ('canceled','unavailable')
     GROUP BY d.year_month ORDER BY d.year_month

Soru: Kategori bazında gelir nedir?
SQL: SELECT p.category_en AS category, SUM(f.gross_revenue) AS revenue
     FROM gold_fact_order_items f
     JOIN gold_dim_product p ON f.product_id = p.product_id
     WHERE f.order_status NOT IN ('canceled','unavailable')
     GROUP BY p.category_en ORDER BY revenue DESC LIMIT 10

Soru: Taksit sayısına göre ortalama ödeme tutarı?
SQL: SELECT fp.payment_installments, AVG(fp.payment_value) AS avg_payment
     FROM gold_fact_payments fp
     GROUP BY fp.payment_installments ORDER BY fp.payment_installments

Soru: Eyaletlere göre ortalama teslimat süresi?
SQL: SELECT c.state, ROUND(AVG(fo.delivery_days), 1) AS avg_delivery_days
     FROM gold_fact_orders fo
     JOIN gold_dim_customer c ON fo.customer_id = c.customer_id
     WHERE fo.delivery_days IS NOT NULL AND fo.order_status = 'delivered'
     GROUP BY c.state ORDER BY avg_delivery_days

Şema:
{schema}"""


def _chat(messages: list[dict], fmt=None, temperature: float = 0.1, model: str | None = None) -> str:
    """Ollama /api/chat çağrısı; yanıt metnini döner."""
    payload = {
        "model": model or MODEL,
        "stream": False,
        "keep_alive": "15m",                # model RAM'de kalsın, sonraki sorular hızlı olsun
        "options": {"temperature": temperature, "num_ctx": 8192},
        "messages": messages,
    }
    if fmt is not None:
        payload["format"] = fmt             # Ollama structured output (JSON schema)
    req = urllib.request.Request(
        f"{OLLAMA_URL}/api/chat",
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=300) as resp:
        body = json.load(resp)
    return body["message"]["content"]


def generate(question: str, schema_doc: str, error_context: str | None = None) -> dict:
    """Soru -> {sql, chart, explanation}. Ollama kapalıysa/başarısızsa exception fırlatır."""
    messages = [
        {"role": "system", "content": SYSTEM.format(schema=schema_doc)},
        {"role": "user", "content": question},
    ]
    if error_context:
        messages.append({
            "role": "user",
            "content": (
                "Ürettiğin sorgu şu hatayla başarısız oldu, hatayı düzeltip "
                f"sorguyu yeniden yaz:\n{error_context}"
            ),
        })
    return json.loads(_chat(messages, fmt=RESPONSE_SCHEMA))


INSIGHT_SYSTEM = """Sen bir e-ticaret veri analistisin. Sana bir soru ve sorgu
sonucu (CSV tablo) verilecek. EN FAZLA 3 cümlelik akıcı Türkçe yorum yaz:
en çarpıcı bulgu + varsa trend/aykırılık + olası iş anlamı.

Kurallar:
- SADECE Türkçe yaz. Başka dilde (İngilizce, Çince vb.) tek kelime bile kullanma.
- YALNIZCA tablodaki verilere dayan; tabloda olmayan hiçbir şey uydurma.
- Bu veri Brezilya e-ticaret (Olist) satış verisidir.
- Sayıları yuvarlayarak ver. Cümle tekrarı yapma. Tabloyu betimleme, yorumla.
- Başlık, madde işareti, giriş cümlesi kullanma; doğrudan yorumu yaz.

Örnek çıktı biçimi:
Gelir Kasım 2017'de yaklaşık 1,2 milyon ile zirve yapmış; bu, Black Friday
dönemine denk gelen belirgin bir sıçramadır. Sonraki aylarda gelir zirvenin
altında kalsa da 2017 başına göre kalıcı olarak daha yüksek bir seviyeye
oturmuştur, bu da müşteri tabanının büyüdüğüne işaret eder."""

_NON_TR = re.compile(r"[一-鿿぀-ヿ가-힯Ѐ-ӿ]")  # CJK/Kiril
_PT_LEAK = re.compile(  # Latin alfabede yazılan ama Türkçe olmayan (Portekizce) sızıntı belirtileri
    r"[ãõ]|\bnão\b|\bvocê\b|\bmuito\b|\bpara\b|\bcompra\b|\bcomprei\b|\brecebi\b",
    re.IGNORECASE,
)
_EN_LEAK = re.compile(  # çeviri adımından sonra başlıklarda kalabilen İngilizce kelimeler
    r"\bdelivery\b|\bproduct\b|\bdelay\b|\bincorrect\b|\bmissing\b|\bquality\b"
    r"|\bissues?\b|\bexpected\b|\bincomplete\b|\bwrong\b|\bthe\b|\band\b",
    re.IGNORECASE,
)


def interpret(question: str, df) -> str:
    """Sorgu sonucunu lokal modele yorumlatır (en fazla 3 cümle Türkçe içgörü)."""
    sample = df.head(20).to_csv(index=False)
    messages = [
        {"role": "system", "content": INSIGHT_SYSTEM},
        {"role": "user", "content": f"Soru: {question}\n\nSonuç ({len(df)} satır, ilk 20):\n{sample}"},
    ]
    text = _chat(messages, temperature=0.2, model=INSIGHT_MODEL).strip()
    if _NON_TR.search(text):  # küçük modeller bazen dil değiştirir; bir kez düzelttir
        messages += [
            {"role": "assistant", "content": text},
            {"role": "user", "content": "Yanıtında Türkçe olmayan karakterler var. "
                                        "Aynı yorumu TAMAMEN Türkçe olarak yeniden yaz."},
        ]
        text = _chat(messages, temperature=0.2, model=INSIGHT_MODEL).strip()
    return text


COMPLAINT_EXTRACT_SYSTEM = """You are an e-commerce customer experience analyst.
You will receive Portuguese low-rating (1-2 star) customer reviews. Identify the
3-5 most common complaint themes across them.

Rules:
- Write your answer in English.
- One line per theme: "- **Short title**: one-sentence explanation grounded in the reviews."
- Base themes only on the given reviews, don't invent anything not present in them.
- No intro sentence — start directly with the bullet list."""

COMPLAINT_TRANSLATE_SYSTEM = """Sen bir çevirmensin. Sana İngilizce, madde madde
yazılmış bir liste verilecek. Bunu TAMAMEN Türkçeye çevir: hem kalın (**) başlıkları
hem açıklama cümlelerini çevir — TEK BİR İngilizce kelime bile bırakma (başlıklar
dahil, en sık atlanan hata budur). Format ve kalın (**) yerleşimini birebir koru,
madde ekleme/çıkarma yapma. Sadece çeviriyi yaz, başka hiçbir şey yazma.

Örnek:
Girdi:  - **Delayed Delivery**: The product did not arrive on time.
Çıktı:  - **Gecikmeli Teslimat**: Ürün zamanında ulaşmadı."""


def summarize_complaints(comments: list[str]) -> str:
    """Düşük puanlı review yorumlarını lokal LLM ile şikayet temalarına özetler.

    İki adımlı: önce İngilizce analiz (küçük modelin en güvenilir olduğu dil),
    sonra ayrı bir çeviri çağrısı — "Portekizce anla + analiz et + Türkçeye çevir"
    tek adımda istendiğinde 3B model sık sık başlıkları Portekizce bırakıyordu.
    """
    sample = "\n---\n".join(c.strip()[:400] for c in comments[:30] if c and c.strip())
    draft = _chat(
        [
            {"role": "system", "content": COMPLAINT_EXTRACT_SYSTEM},
            {"role": "user", "content": sample},
        ],
        temperature=0.15, model=INSIGHT_MODEL,
    ).strip()

    def _translate(history: list[dict]) -> str:
        return _chat(history, temperature=0.1, model=INSIGHT_MODEL).strip()

    messages = [
        {"role": "system", "content": COMPLAINT_TRANSLATE_SYSTEM},
        {"role": "user", "content": draft},
    ]
    text = _translate(messages)
    if _NON_TR.search(text) or _PT_LEAK.search(text) or _EN_LEAK.search(text):
        # küçük model bazen çeviriyi yarım bırakıyor; en fazla BİR kez düzelttir
        # (tekrar tekrar düzelttirmek modelin bağlamda kaybolup kaliteyi daha da
        # bozmasına yol açıyor — bkz. interpret()'teki aynı tek-seferlik desen)
        messages += [
            {"role": "assistant", "content": text},
            {"role": "user", "content": "Yanıtında hâlâ Türkçe olmayan kelimeler var. "
                                        "Aynı listeyi TAMAMEN Türkçe kelimelerle yeniden çevir."},
        ]
        text = _translate(messages)
    return text


def ask(question: str, schema_doc: str, max_attempts: int = 3):
    """Soru -> (spec, df). SQL hatalıysa hatayı modele geri verip düzelttirir."""
    error = None
    for _ in range(max_attempts):
        spec = generate(question, schema_doc, error_context=error)
        try:
            return spec, run_query(spec["sql"])
        except Exception as exc:
            error = f"SQL: {spec['sql']}\nHata: {exc}"
    raise RuntimeError(f"{max_attempts} denemede geçerli sorgu üretilemedi. Son hata: {error}")


def validate_sql(sql: str) -> str:
    """Salt-okunur guardrail: sadece tek SELECT/WITH sorgusuna izin ver."""
    cleaned = sql.strip().rstrip(";").strip()
    if not re.match(r"^(select|with)\b", cleaned, re.IGNORECASE):
        raise ValueError("Yalnızca SELECT/WITH sorgularına izin verilir.")
    if FORBIDDEN.search(cleaned):
        raise ValueError("Sorguda izin verilmeyen bir ifade var (DDL/DML engellendi).")
    if ";" in cleaned:
        raise ValueError("Tek sorguya izin verilir (';' bulundu).")
    return cleaned


def run_query(sql: str):
    con = connect()
    df = con.execute(validate_sql(sql)).fetchdf()
    con.close()
    return df
