# -*- coding: utf-8 -*-
"""Akış uyarısının eşiğini geçmiş veriden seçer (Z8). sorgular_log.py'nin yazdığı CSV'leri kullanır.

  docker compose exec araclar python analiz/esik_analizi.py

Patlama aralığı veriden bulunur: her günün en yüksek 5xx oranlı saati (t2_gun_en_kotu_saat.csv) ve o saatin
dakika dakika oranı (t2_patlama_dakika.csv) — oran %50'nin üstünde olan dakikalar patlama sayılır.
Her aday eşik için: kaç pencere eşiği aşıyor, bunların kaçı patlamayla örtüşmüyor (yanlış alarm), kaç günün
patlaması yakalanıyor. Seçim kuralı: 14 günün hepsini yakalayan, yanlış alarmı en az eşik.
"""
import csv, sys
from datetime import datetime, timedelta
sys.path.insert(0, "/kit/is")
from olcum import kaydet

V = "/kit/analiz/veri"
pencereler = [r for r in csv.DictReader(open(f"{V}/t_pencere5_oran.csv")) if int(r["istek"]) >= 50]
en_kotu = list(csv.DictReader(open(f"{V}/t2_gun_en_kotu_saat.csv")))
dakika = list(csv.DictReader(open(f"{V}/t2_patlama_dakika.csv")))
patlama_dk = [int(r["dk"]) for r in dakika if float(r["oran"]) > 0.5]
sure_dk = max(patlama_dk) + 1 if patlama_dk else 0
print(f"patlama dakikaları (en kötü saatlerin ortak deseni): {patlama_dk} → süre {sure_dk} dk")

patlamalar = []
for e in en_kotu:   # 'tarih' UTC günü, 'saat_tr' TR saati → aynı UTC gününün (saat_tr − 3) mod 24. saati
    bas = datetime.fromisoformat(e["tarih"]) + timedelta(hours=(int(e["saat_tr"]) - 3) % 24)
    patlamalar.append((bas, bas + timedelta(minutes=sure_dk)))


def ortusen(pbas):
    s = datetime.fromisoformat(pbas[:19])
    return [i for i, (a, b) in enumerate(patlamalar) if s < b and s + timedelta(minutes=5) > a]


secilen = None
print(f"{'eşik':>5} {'aşan':>6} {'yanlış alarm':>13} {'yakalanan gün':>14}")
for esik in [0.10, 0.12, 0.15, 0.18, 0.20, 0.25, 0.30, 0.40]:
    asan = [p for p in pencereler if float(p["oran"]) > esik]
    yanlis = [p for p in asan if not ortusen(p["pencere_bas"])]
    gunler = {i for p in asan for i in ortusen(p["pencere_bas"])}
    print(f"{esik:5.2f} {len(asan):6d} {len(yanlis):6d} ({len(yanlis)/len(pencereler):6.2%}) {len(gunler):8d}/{len(patlamalar)}")
    kaydet("esik_analizi", f"esik_{esik}", 1, len(yanlis), "yanlış alarm penceresi",
           f"{len(pencereler)} pencere (5 dk/30 s), 14 gün", f"aşan={len(asan)} yakalanan_gün={len(gunler)}")
    if secilen is None and len(gunler) == len(patlamalar) and not yanlis:
        secilen = esik
print(f"\nseçilen eşik: {secilen} (14/14 günü yakalayan ve yanlış alarmı sıfır olan en küçük aday)")
