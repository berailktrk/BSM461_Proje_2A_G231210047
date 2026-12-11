# -*- coding: utf-8 -*-
"""Hedef klasör (SeaweedFS filer API) ilk kez değişene kadar bekler; değişikliği basar ve çıkar.
  python3 testler/klasor_izle.py /buckets/islenmis/kesme_parquet [zaman_asimi_s]
Kesme deneyi bununla "dosyalar tam yazılırken" anını yakalar."""
import json, sys, time, urllib.request
yol, zaman_asimi = sys.argv[1], float(sys.argv[2]) if len(sys.argv) > 2 else 300


def liste():
    istek = urllib.request.Request(f"http://s3:8888{yol}/?limit=10000", headers={"Accept": "application/json"})
    return {e["FullPath"].rsplit("/", 1)[1] for e in (json.load(urllib.request.urlopen(istek, timeout=5)).get("Entries") or [])}


ilk, bas = liste(), time.time()
while time.time() - bas < zaman_asimi:
    simdi = liste()
    if simdi != ilk:
        print(f"değişti: +{sorted(simdi - ilk)[:3]} −{sorted(ilk - simdi)[:3]} (toplam {len(ilk)}→{len(simdi)})")
        sys.exit(0)
    time.sleep(0.2)
print("zaman aşımı: klasör değişmedi"); sys.exit(1)
