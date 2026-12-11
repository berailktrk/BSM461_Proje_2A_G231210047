# -*- coding: utf-8 -*-
"""Z0 mimari diyagramı → analiz/grafikler/mimari.png (rapor ve sunumun ilk slaytı).

  docker compose exec araclar python analiz/mimari.py
"""
import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

os.makedirs("/kit/analiz/grafikler", exist_ok=True)
MAVI, TURUNCU, GRI, METIN, IKINCIL = "#257de0", "#f47230", "#bdbdbd", "#191919", "#666666"
fig, ax = plt.subplots(figsize=(12, 6.2))
ax.set_xlim(0, 12); ax.set_ylim(0, 6.2); ax.axis("off")


def kutu(x, y, w, h, baslik, alt, renk):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.08",
                                fc="white", ec=renk, lw=1.8))
    ax.text(x + w / 2, y + h - 0.22, baslik, ha="center", va="top", fontsize=10, weight="bold", color=METIN)
    ax.text(x + w / 2, y + h - 0.52, alt, ha="center", va="top", fontsize=7.6, color=IKINCIL, linespacing=1.35)


def ok(x1, y1, x2, y2, etiket="", renk=METIN):
    ax.annotate("", (x2, y2), (x1, y1), arrowprops=dict(arrowstyle="-|>", color=renk, lw=1.3))
    if etiket:
        ax.text((x1 + x2) / 2, (y1 + y2) / 2 + 0.1, etiket, ha="center", fontsize=7, color=IKINCIL)


ax.text(0.1, 6.0, "Akış yolu (saniyeler)", color=TURUNCU, fontsize=9, weight="bold")
ax.text(0.1, 2.65, "Toplu yol (geçmiş, 14 gün)", color=MAVI, fontsize=9, weight="bold")
# akış
kutu(0.1, 4.2, 1.9, 1.5, "Üretici", "kit uretici.py\nacks=all, idempotent\nanahtar = ip", TURUNCU)
kutu(2.5, 4.2, 2.0, 1.5, "Kafka", "web-loglari\n6 bölüm, RF=1 (kit)\nsaklama 7 gün", TURUNCU)
kutu(5.0, 3.9, 2.6, 2.1, "Spark Structured\nStreaming", "\n\nwatermark 3 dk · tetik 5 s\nuyarı: 5 dk/30 s pencere\nyavaş yol: 1 dk p95\ncheckpoint → S3", TURUNCU)
kutu(8.2, 4.75, 1.9, 1.1, "Elasticsearch", "log-olaylar · log-uyari\nlog-yol-gecikme", TURUNCU)
kutu(10.4, 4.75, 1.5, 1.1, "Kibana", "pano\n(Z9)", TURUNCU)
kutu(8.2, 3.25, 1.9, 1.2, "Delta (S3)", "akis_*/bronz (kayıpsız)\nakis_*/dakika_sayim", TURUNCU)
ok(2.0, 4.95, 2.5, 4.95); ok(4.5, 4.95, 5.0, 4.95)
ok(7.6, 5.3, 8.2, 5.3, "foreachBatch, _id"); ok(7.6, 4.0, 8.2, 3.9, "tam bir kez")
ok(10.1, 5.3, 10.4, 5.3)
# toplu
kutu(0.1, 0.4, 1.9, 1.9, "S3 · ham", "SeaweedFS\nham/log/tarih=*/\nJSON satırları\n+ ip_bilgisi.csv", MAVI)
kutu(2.5, 0.4, 2.6, 1.9, "Spark toplu ETL", "karantina · tekrar ayıklama\nbroadcast join (ip_bilgisi)\nKVKK: ip → tuzlu SHA-256\ntarih bölümlü yazma", MAVI)
kutu(5.6, 1.25, 2.3, 1.05, "Parquet (islenmis)", "snappy, tarih bölümlü\n14 dosya, 50 MB", MAVI)
kutu(5.6, 0.1, 2.3, 1.0, "Delta (tablolar)", "log · log_karantina\nUPDATE, zaman yolculuğu", MAVI)
kutu(8.4, 0.4, 3.5, 1.9, "Analiz", "T1 saatlik trafik + bot\nT2 5xx yolları + patlama saati\nZ3/Z5 ölçümleri (Spark, DuckDB)\n→ akış eşiği 0,18 (esik_analizi)", MAVI)
ok(2.0, 1.35, 2.5, 1.35); ok(5.1, 1.75, 5.6, 1.75); ok(5.1, 0.8, 5.6, 0.6)
ok(7.9, 1.75, 8.4, 1.5); ok(7.9, 0.6, 8.4, 1.0)
ok(10.1, 2.3, 6.3, 3.9, "eşik", renk=GRI)
fig.tight_layout()
fig.savefig("/kit/analiz/grafikler/mimari.png", dpi=160)
print("analiz/grafikler/mimari.png")
