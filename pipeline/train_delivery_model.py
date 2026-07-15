"""Teslimat gecikmesi tahmin modelini eğitir ve diske kaydeder.

Çalıştırma:
    .venv/bin/python -m pipeline.train_delivery_model
"""
from __future__ import annotations

from pipeline.delivery_model import MODEL_PATH, train

if __name__ == "__main__":
    metrics = train()
    print(f"Eğitim: {metrics['n_train']:,} satır | Test: {metrics['n_test']:,} satır")
    print(f"Gerçek gecikme oranı: %{metrics['late_rate'] * 100:.1f}")
    print(f"ROC-AUC: {metrics['roc_auc']:.3f}")
    print()
    print(metrics["report"])
    print(f"Model kaydedildi: {MODEL_PATH}")
