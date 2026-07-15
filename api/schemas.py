"""API sözleşmesi: istek/yanıt şemaları (Pydantic).

Alan sınırları (ge/le) ve örnekler burada tanımlı olduğu için FastAPI'nin
ürettiği Swagger dokümantasyonu (/docs) otomatik olarak doğru tip/aralık
bilgisini gösterir.
"""
from __future__ import annotations

from pydantic import BaseModel, Field


class DeliveryPredictionRequest(BaseModel):
    customer_state: str = Field(..., description="Müşteri eyaleti (2 harf, ör. SP)", examples=["SP"])
    seller_state: str = Field(..., description="Satıcı eyaleti (2 harf, ör. RJ)", examples=["RJ"])
    category_en: str = Field(..., description="Ürün kategorisi (İngilizce)", examples=["bed_bath_table"])
    n_items: int = Field(1, ge=1, le=50, description="Sipariş kalemi adedi")
    total_price: float = Field(..., ge=0, description="Toplam ürün fiyatı (R$)", examples=[120.0])
    total_freight: float = Field(..., ge=0, description="Toplam kargo ücreti (R$)", examples=[20.0])
    avg_weight_g: float = Field(500.0, ge=0, description="Ortalama ürün ağırlığı (gram)")
    estimated_days: int = Field(..., ge=1, le=120, description="Satıcının verdiği tahmini teslimat süresi (gün)")
    month: int = Field(..., ge=1, le=12, description="Satın alma ayı (1-12)")
    day_of_week: int = Field(..., ge=0, le=6, description="Satın alma günü (0=Pazartesi .. 6=Pazar)")


class DeliveryPredictionResponse(BaseModel):
    late_probability: float = Field(..., description="Gecikme olasılığı (0-1)")
    risk_level: str = Field(..., description="Düşük / Orta / Yüksek")
    model_version: str = Field(..., description="Modelin eğitildiği dosyanın değişim zamanı")


class HealthResponse(BaseModel):
    status: str
    model_loaded: bool
    model_path: str


class OptionsResponse(BaseModel):
    states: list[str]
    categories: list[str]
