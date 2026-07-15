"""Teslimat gecikmesi tahmin modelini REST API olarak sunar.

`pipeline/delivery_model.py`'deki aynı eğitilmiş model hem Streamlit
arayüzünden (`app/app.py`, "Teslimat Tahmini" sekmesi) hem de bu API'den
kullanılır -- tek model kaynağı, iki istemci. Bu servis, modeli bir
Streamlit widget'ından bağımsız, kendi API sözleşmesi (Pydantic şemaları)
ve health-check'i olan, container'a alınabilir bir birim haline getirir.

Çalıştırma:
    .venv/bin/uvicorn api.main:app --reload --port 8000
Swagger UI: http://localhost:8000/docs
"""
from __future__ import annotations

import sys
import time
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import RedirectResponse

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from pipeline import delivery_model  # noqa: E402

from api.schemas import (  # noqa: E402
    DeliveryPredictionRequest,
    DeliveryPredictionResponse,
    HealthResponse,
    OptionsResponse,
)

_state: dict = {"model": None, "states": set(), "categories": set()}


@asynccontextmanager
async def lifespan(app: FastAPI):
    _state["model"] = delivery_model.load_or_train()
    _state["states"] = set(delivery_model.state_options())
    _state["categories"] = set(delivery_model.category_options())
    yield
    _state.clear()


app = FastAPI(
    title="Olist Teslimat Gecikmesi Tahmin API'si",
    description=(
        "Star schema (dbt/DuckDB) üzerinde eğitilmiş bir Lojistik Regresyon "
        "modelini REST API olarak sunar. Yalnızca sipariş anında zaten bilinen "
        "bilgiler kullanılır (fiyat, kargo, kategori, eyaletler, tahmini gün) "
        "-- veri sızıntısı yoktur."
    ),
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/", include_in_schema=False)
def root() -> RedirectResponse:
    return RedirectResponse(url="/docs")


@app.get("/health", response_model=HealthResponse, tags=["Operasyon"])
def health() -> HealthResponse:
    return HealthResponse(
        status="ok" if _state["model"] is not None else "model yüklenmedi",
        model_loaded=_state["model"] is not None,
        model_path=str(delivery_model.MODEL_PATH),
    )


@app.get("/options", response_model=OptionsResponse, tags=["Operasyon"])
def options() -> OptionsResponse:
    """/predict için geçerli eyalet ve kategori değerlerini listeler."""
    return OptionsResponse(
        states=sorted(_state["states"]),
        categories=sorted(_state["categories"]),
    )


@app.post("/predict", response_model=DeliveryPredictionResponse, tags=["Tahmin"])
def predict(req: DeliveryPredictionRequest) -> DeliveryPredictionResponse:
    if _state["model"] is None:
        raise HTTPException(status_code=503, detail="Model henüz yüklenmedi.")

    for field in ("customer_state", "seller_state"):
        value = getattr(req, field)
        if _state["states"] and value not in _state["states"]:
            raise HTTPException(
                status_code=422,
                detail=f"Bilinmeyen {field}: {value!r}. Geçerli değerler için GET /options'a bakın.",
            )

    proba = delivery_model.predict_late_probability(_state["model"], req.model_dump())
    risk = "Yüksek" if proba >= 0.5 else ("Orta" if proba >= 0.25 else "Düşük")
    model_version = (
        time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(delivery_model.MODEL_PATH.stat().st_mtime))
        if delivery_model.MODEL_PATH.exists() else "unknown"
    )

    return DeliveryPredictionResponse(
        late_probability=round(proba, 4), risk_level=risk, model_version=model_version,
    )
