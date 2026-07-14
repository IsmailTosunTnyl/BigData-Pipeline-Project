"""Shared visual system for the Streamlit control room."""
from __future__ import annotations

import plotly.graph_objects as go
import plotly.io as pio
import streamlit as st

COLORS = {
    "canvas": "#F2F1EC",
    "surface": "#FBFAF7",
    "raised": "#FFFFFF",
    "ink": "#17201E",
    "muted": "#68716D",
    "border": "#DADDD6",
    "grid": "#E8E9E4",
    "primary": "#0E766E",
    "primary_dark": "#095E58",
    "amber": "#D98A20",
    "danger": "#C94B4B",
    "blue": "#3976C5",
    "violet": "#7456A6",
    "coral": "#D45E52",
}

SERIES = [COLORS["primary"], COLORS["blue"], COLORS["violet"], COLORS["amber"], COLORS["coral"]]


def apply_plot_theme() -> None:
    template = go.layout.Template(
        layout=go.Layout(
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(0,0,0,0)",
            font=dict(family="Inter, ui-sans-serif, system-ui", color=COLORS["ink"], size=13),
            title=dict(font=dict(size=15, color=COLORS["ink"]), x=0, xanchor="left"),
            colorway=SERIES,
            margin=dict(l=28, r=16, t=54, b=30),
            hoverlabel=dict(bgcolor=COLORS["ink"], bordercolor=COLORS["ink"], font_color="white"),
            xaxis=dict(gridcolor=COLORS["grid"], zeroline=False, linecolor=COLORS["border"]),
            yaxis=dict(gridcolor=COLORS["grid"], zeroline=False, linecolor=COLORS["border"]),
            legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
        )
    )
    pio.templates["control_room"] = template


def inject_css() -> None:
    st.markdown(
        """
<style>
:root {
  --canvas:#F2F1EC; --surface:#FBFAF7; --raised:#FFFFFF; --ink:#17201E;
  --muted:#68716D; --border:#DADDD6; --primary:#0E766E; --primary-dark:#095E58;
  --amber:#D98A20; --danger:#C94B4B; --nav:#151B1A;
}
html, body, [class*="css"] { font-family: Inter, ui-sans-serif, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; }
[data-testid="stAppViewContainer"] { background:var(--canvas); color:var(--ink); }
[data-testid="stMainBlockContainer"] { max-width:1500px; padding:2rem 2.4rem 4rem; }
[data-testid="stHeader"] { background:rgba(242,241,236,.88); backdrop-filter:blur(14px); }
#MainMenu, footer { visibility:hidden; }

/* Sidebar / product rail */
[data-testid="stSidebar"] { background:var(--nav); border-right:1px solid #26302E; }
[data-testid="stSidebar"] * { color:#E8ECE9; }
[data-testid="stSidebar"] [data-testid="stMarkdownContainer"] p,
[data-testid="stSidebar"] [data-testid="stCaptionContainer"] { color:#9AA7A2 !important; }
[data-testid="stSidebar"] h1 { font-size:1.05rem !important; letter-spacing:-.02em; }
[data-testid="stSidebar"] [data-testid="stAlert"] { background:#202927; border:1px solid #33403D; }
[data-testid="stSidebar"] button { border-color:#3A4945 !important; background:#202927 !important; }
[data-testid="stSidebar"] button:hover { border-color:#74A9A3 !important; background:#293532 !important; }

/* Type hierarchy */
h1,h2,h3,h4 { color:var(--ink) !important; letter-spacing:-.035em; }
h1 { font-size:2rem !important; font-weight:650 !important; }
h2 { font-size:1.35rem !important; font-weight:650 !important; }
h3 { font-size:1.02rem !important; font-weight:650 !important; }
p { line-height:1.55; }
[data-testid="stCaptionContainer"] { color:var(--muted); }
code, pre, [data-testid="stMetricValue"] { font-variant-numeric:tabular-nums; }

/* Navigation */
.stTabs [data-baseweb="tab-list"] {
  gap:3px; background:#E7E7E1; border:1px solid var(--border); border-radius:11px;
  padding:4px; overflow-x:auto; scrollbar-width:none;
}
.stTabs [data-baseweb="tab"] {
  height:38px; padding:0 14px; border-radius:8px; color:var(--muted); font-size:.82rem;
  font-weight:600; white-space:nowrap; transition:background .15s ease,color .15s ease;
}
.stTabs [aria-selected="true"] { background:var(--raised) !important; color:var(--ink) !important; box-shadow:0 1px 3px rgba(23,32,30,.08); }
.stTabs [data-baseweb="tab-highlight"], .stTabs [data-baseweb="tab-border"] { display:none; }

/* Cards and metrics */
div[data-testid="stMetric"] {
  background:var(--surface); border:1px solid var(--border); border-radius:12px;
  padding:18px 20px 15px; box-shadow:0 1px 2px rgba(23,32,30,.035); min-height:116px;
}
div[data-testid="stMetricLabel"] { color:var(--muted); font-size:.75rem; font-weight:650; text-transform:uppercase; letter-spacing:.07em; }
div[data-testid="stMetricValue"] { color:var(--ink); font-size:1.85rem; letter-spacing:-.045em; }
.hero-card {
  position:relative; overflow:hidden; background:var(--nav); border:1px solid #2D3735;
  border-radius:16px; padding:32px 34px; color:#F6F8F6; margin:1.15rem 0 1.15rem;
}
.hero-card:after { content:""; position:absolute; width:260px; height:260px; right:-90px; top:-120px; border:1px solid rgba(132,190,182,.18); border-radius:50%; box-shadow:0 0 0 38px rgba(132,190,182,.035),0 0 0 76px rgba(132,190,182,.025); }
.hero-card .eyebrow { color:#82BDB6; font:600 .7rem/1 ui-monospace,SFMono-Regular,monospace; letter-spacing:.14em; text-transform:uppercase; margin-bottom:14px; }
.hero-card h1 { color:white !important; margin:0 0 8px; font-size:2.15rem !important; max-width:760px; }
.hero-card p { color:#B8C2BE; margin:0; max-width:720px; font-size:.96rem; }
.nav-card { background:var(--surface); border:1px solid var(--border); border-radius:12px; padding:20px; min-height:150px; height:100%; transition:transform .16s ease,border-color .16s ease; }
.nav-card:hover { transform:translateY(-2px); border-color:#AEB8B3; }
.nav-card h4 { margin:0 0 9px; font-size:.94rem; }
.nav-card p { margin:0; color:var(--muted); font-size:.82rem; line-height:1.5; }
.section-kicker { color:var(--primary); font:650 .68rem/1.2 ui-monospace,SFMono-Regular,monospace; text-transform:uppercase; letter-spacing:.13em; margin:1.4rem 0 .35rem; }
.page-deck { color:var(--muted); max-width:760px; margin:-.4rem 0 1.35rem; }
.status-chip { display:inline-flex; align-items:center; gap:7px; border:1px solid var(--border); background:var(--surface); border-radius:999px; padding:5px 9px; color:var(--muted); font-size:.72rem; font-weight:650; }
.status-chip:before { content:""; width:7px; height:7px; border-radius:50%; background:var(--primary); box-shadow:0 0 0 3px rgba(14,118,110,.12); }

/* Controls, tables and charts */
button[kind="primary"] { background:var(--primary) !important; border-color:var(--primary) !important; color:white !important; }
button[kind="primary"]:hover { background:var(--primary-dark) !important; border-color:var(--primary-dark) !important; }
.stButton button, .stDownloadButton button { border-radius:8px; font-weight:600; min-height:40px; transition:all .15s ease; }
[data-baseweb="select"] > div, [data-baseweb="input"] > div, [data-baseweb="base-input"] { background:var(--raised) !important; border-color:var(--border) !important; border-radius:8px !important; }
[data-testid="stDataFrame"], [data-testid="stPlotlyChart"] { background:var(--surface); border:1px solid var(--border); border-radius:12px; overflow:hidden; padding:5px; }
[data-testid="stExpander"] { background:var(--surface); border:1px solid var(--border) !important; border-radius:10px !important; }
[data-testid="stAlert"] { border-radius:10px; border-width:1px; }
hr { border-color:var(--border) !important; }

/* Architecture flow */
.arch-flow { display:grid; grid-template-columns:repeat(4,1fr); gap:10px; margin:1rem 0 1.4rem; }
.arch-node { position:relative; background:var(--surface); border:1px solid var(--border); border-radius:12px; padding:18px; min-height:120px; }
.arch-node:not(:last-child):after { content:"→"; position:absolute; right:-17px; top:44px; z-index:2; width:24px; height:24px; text-align:center; color:var(--primary); background:var(--canvas); font-weight:700; }
.arch-node b { display:block; font-size:.78rem; text-transform:uppercase; letter-spacing:.08em; margin-bottom:8px; }
.arch-node span { color:var(--muted); font-size:.8rem; line-height:1.45; }

@media(max-width:900px) {
  [data-testid="stMainBlockContainer"] { padding:1.25rem 1rem 3rem; }
  .hero-card { padding:25px 22px; }
  .hero-card h1 { font-size:1.65rem !important; }
  .arch-flow { grid-template-columns:1fr 1fr; }
  .arch-node:after { display:none; }
  div[data-testid="stHorizontalBlock"] { flex-wrap:wrap; }
  div[data-testid="stHorizontalBlock"] > div { min-width:260px; flex:1 1 45% !important; }
}
@media(max-width:560px) {
  .arch-flow { grid-template-columns:1fr; }
  div[data-testid="stHorizontalBlock"] > div { min-width:100%; flex-basis:100% !important; }
}
@media(prefers-reduced-motion:reduce) { *,*:before,*:after { scroll-behavior:auto !important; transition:none !important; animation:none !important; } }
</style>
""",
        unsafe_allow_html=True,
    )


def page_intro(kicker: str, title: str, description: str) -> None:
    st.markdown(f'<div class="section-kicker">{kicker}</div>', unsafe_allow_html=True)
    st.title(title)
    st.markdown(f'<div class="page-deck">{description}</div>', unsafe_allow_html=True)


def architecture_flow() -> None:
    st.markdown(
        """
<div class="arch-flow">
  <div class="arch-node"><b>01 · Kaynak</b><span>Olist CSV koleksiyonu<br>9 ham veri kümesi</span></div>
  <div class="arch-node"><b>02 · Bronze</b><span>Değişmez Parquet kopyası<br>izlenebilir ham katman</span></div>
  <div class="arch-node"><b>03 · Silver</b><span>Tip düzeltme, temizlik<br>ve tekilleştirme</span></div>
  <div class="arch-node"><b>04 · Gold</b><span>Fact + dimension modeli<br>analize hazır görünüm</span></div>
</div>
""",
        unsafe_allow_html=True,
    )
