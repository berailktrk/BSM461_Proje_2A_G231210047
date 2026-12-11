# -*- coding: utf-8 -*-
"""Ölçüm kaydı: her ölçüm kanit/olcumler.csv'ye bir satır olarak eklenir.

Yönergenin ölçüm kuralı: her sayının yanında veri boyutu, makine ve tekrar sayısı yazılır.
Makine bilgisi kapsayıcının içinden okunur (Docker'a ayrılan CPU/bellek), ana makine bilgisi README'de.
"""
import csv, os, time
from datetime import datetime, timezone

DOSYA = "/kit/kanit/olcumler.csv"
ALANLAR = ["zaman_utc", "olcum", "degisken", "tekrar", "deger", "birim", "veri", "makine", "not"]


def makine():
    bellek_gb = 0.0
    try:
        with open("/proc/meminfo") as f:
            bellek_gb = int(f.readline().split()[1]) / 1024 / 1024
    except OSError:
        pass
    return f"docker {os.cpu_count()} cpu / {bellek_gb:.1f} GB"


def kaydet(olcum, degisken, tekrar, deger, birim, veri="", not_=""):
    yeni = not os.path.exists(DOSYA)
    with open(DOSYA, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=ALANLAR)
        if yeni:
            w.writeheader()
        w.writerow({"zaman_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "olcum": olcum, "degisken": degisken, "tekrar": tekrar,
                    "deger": round(deger, 4) if isinstance(deger, float) else deger,
                    "birim": birim, "veri": veri, "makine": makine(), "not": not_})


def explain_kaydet(df, dosya, baslik=""):
    """explain(mode="formatted") çıktısını kanit/ altına yazar (PySpark explain'i Python print ile basar)."""
    import contextlib, io
    tampon = io.StringIO()
    with contextlib.redirect_stdout(tampon):
        df.explain(mode="formatted")
    with open(f"/kit/kanit/{dosya}", "w", encoding="utf-8") as f:
        f.write((f"# {baslik}\n\n" if baslik else "") + tampon.getvalue())
    return tampon.getvalue()


def sure_olc(fn, tekrar=3, isinma=True):
    """fn'i önce bir kez ısınma için (kaydedilmez), sonra `tekrar` kez çalıştırır; süreleri döndürür (H01 §7)."""
    if isinma:
        fn()
    sureler = []
    for _ in range(tekrar):
        t0 = time.perf_counter()
        fn()
        sureler.append(time.perf_counter() - t0)
    return sureler
