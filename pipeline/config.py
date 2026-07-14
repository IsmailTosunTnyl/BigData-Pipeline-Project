"""Merkezi yapılandırma: yollar, tablo tanımları, katmanlar."""
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent

RAW_DIR = PROJECT_ROOT / "data" / "raw"          # Kaggle CSV'leri
LAKE_DIR = PROJECT_ROOT / "data" / "lake"        # katmanlı Parquet deposu
BRONZE_DIR = LAKE_DIR / "bronze"                 # ham CSV -> Parquet (1:1)
SILVER_DIR = LAKE_DIR / "silver"                 # temizlenmiş / de-dup
GOLD_DIR = LAKE_DIR / "gold"                     # star schema (fact + dim)
MANIFEST_PATH = LAKE_DIR / "manifest.json"       # otomasyonun durum dosyası
DUCKDB_PATH = LAKE_DIR / "warehouse.duckdb"
MODELS_DIR = LAKE_DIR / "models"                 # eğitilmiş ML modelleri (ör. teslimat gecikmesi)

# CSV dosya adı -> kısa tablo adı
RAW_TABLES = {
    "olist_orders_dataset.csv": "orders",
    "olist_order_items_dataset.csv": "order_items",
    "olist_order_payments_dataset.csv": "payments",
    "olist_order_reviews_dataset.csv": "reviews",
    "olist_customers_dataset.csv": "customers",
    "olist_sellers_dataset.csv": "sellers",
    "olist_products_dataset.csv": "products",
    "olist_geolocation_dataset.csv": "geolocation",
    "product_category_name_translation.csv": "category_translation",
}

LAYERS = ("bronze", "silver", "gold")
