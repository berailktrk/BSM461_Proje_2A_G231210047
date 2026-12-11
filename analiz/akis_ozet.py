# -*- coding: utf-8 -*-
"""Akış ilerleme günlüğünün özeti: sorgu başına tetikleme süresi dağılımı, durum boyutu, geç atılan.

  python analiz/akis_ozet.py kanit/akis-ilerleme-ana.jsonl [etiket]

Tetikleme süresi (triggerExecution) uyarı gecikmesinin işleme payıdır: bir olay en kötü (tetik aralığı +
tetikleme süresi) sonra uyarı çıktısına yansır. Sonuçlar kanit/olcumler.csv'ye de yazılır (etiketle).
"""
import json, sys
from collections import defaultdict
sys.path.insert(0, "/kit/is")

dosya = sys.argv[1]
etiket = sys.argv[2] if len(sys.argv) > 2 else dosya
kayit = [json.loads(s) for s in open(dosya, encoding="utf-8")]
sorgu = defaultdict(list)
for k in kayit:
    sorgu[k["sorgu"]].append(k)


def yuzdelik(x, p):
    x = sorted(x)
    return x[min(len(x) - 1, int(p * len(x)))] if x else 0


try:
    from olcum import kaydet
except ImportError:                       # ana makinede çalışırsa yalnızca yazdır
    kaydet = None
print(f"{'sorgu':13s} {'batch':>5s} {'girdi':>9s} {'p50 ms':>7s} {'p95 ms':>7s} {'max ms':>7s} {'en çok durum':>13s} {'geç atılan':>10s}")
for ad, v in sorted(sorgu.items()):
    dolu = [k for k in v if k["girdi"]]
    d = [k["sure_ms"].get("triggerExecution", 0) for k in dolu]
    durum = max((sum(x or 0 for x in k["durum_satir"]) for k in v), default=0)
    gec = sum(sum(x or 0 for x in k["gec_atilan"]) for k in v)
    print(f"{ad:13s} {len(dolu):5d} {sum(k['girdi'] for k in v):9d} {yuzdelik(d, .5):7d} {yuzdelik(d, .95):7d} "
          f"{max(d, default=0):7d} {durum:13d} {gec:10d}")
    if kaydet:
        for p, deger in [("p50", yuzdelik(d, .5)), ("p95", yuzdelik(d, .95)), ("max", max(d, default=0))]:
            kaydet("akis_tetikleme_ms", f"{etiket}_{ad}_{p}", 1, deger, "ms", f"{sum(k['girdi'] for k in v)} girdi satırı",
                   f"{len(dolu)} dolu batch; en çok durum satırı={durum}; geç atılan={gec}")
