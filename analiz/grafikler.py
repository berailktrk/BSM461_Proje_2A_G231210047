# -*- coding: utf-8 -*-
"""Rapor grafikleri (PNG) — analiz/veri/*.csv ve kanit/olcumler.csv'den.

  docker compose exec araclar python analiz/grafikler.py

Her grafiğin altında bulgu cümlesi raporda; burada yalnızca çizim. Tek eksen kuralı: farklı ölçekli iki ölçü
aynı grafiğe konmaz (boyut ve süre ayrı grafiklerde).
"""
import csv, os, statistics
from collections import defaultdict
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

V, C = "/kit/analiz/veri", "/kit/analiz/grafikler"
os.makedirs(C, exist_ok=True)
MAVI, TURUNCU, GRI, METIN, IKINCIL = "#257de0", "#f47230", "#d9d9d9", "#191919", "#666666"
plt.rcParams.update({"font.size": 10, "axes.edgecolor": GRI, "axes.labelcolor": IKINCIL, "xtick.color": IKINCIL,
                     "ytick.color": IKINCIL, "axes.spines.top": False, "axes.spines.right": False,
                     "axes.grid": True, "grid.color": "#eeeeee", "axes.axisbelow": True, "text.color": METIN})
oku = lambda ad: list(csv.DictReader(open(f"{V}/{ad}.csv", encoding="utf-8")))


def kaydet(fig, ad, baslik):
    fig.axes[0].set_title(baslik, loc="left", fontsize=11, color=METIN)
    fig.tight_layout()
    fig.savefig(f"{C}/{ad}.png", dpi=150)
    plt.close(fig)
    print(f"  {C}/{ad}.png")


# 1 — T1 saatlik trafik, bot / insan yığılmış
t1 = oku("t1_saatlik_trafik")
saat = [int(r["saat_tr"]) for r in t1]
gun = 14
bot = [int(r["bot_istek"]) / gun for r in t1]
insan = [(int(r["istek"]) - int(r["bot_istek"])) / gun for r in t1]
fig, ax = plt.subplots(figsize=(8, 3.6))
ax.bar(saat, insan, color=MAVI, width=0.8, label="insan", edgecolor="white", linewidth=1)
ax.bar(saat, bot, bottom=insan, color=TURUNCU, width=0.8, label="bot (ajan imzası veya veri merkezi IP)",
       edgecolor="white", linewidth=1)
ax.set_xticks(range(0, 24, 2)); ax.set_xlabel("saat (TR)"); ax.set_ylabel("günlük ortalama istek")
ax.legend(frameon=False, loc="upper left")
kaydet(fig, "g1-saatlik-trafik", "T1 · Saatlik trafik ve bot payı (14 gün ortalaması)")

# 2 — T2 yol şablonuna göre 5xx oranı
t2 = sorted(oku("t2_hata_yollari"), key=lambda r: float(r["hata_orani"]))
fig, ax = plt.subplots(figsize=(8, 4))
ax.barh([r["yol_sablon"] for r in t2], [100 * float(r["hata_orani"]) for r in t2], color=MAVI, height=0.6)
for i, r in enumerate(t2):
    ax.text(100 * float(r["hata_orani"]) + 0.05, i, f"%{100*float(r['hata_orani']):.2f}  ({int(r['hata_5xx']):,} hata)".replace(",", "."),
            va="center", fontsize=8, color=IKINCIL)
ax.set_xlabel("5xx oranı (%)"); ax.set_xlim(0, 9); ax.grid(axis="y", visible=False)
kaydet(fig, "g2-hata-yollari", "T2 · Yol şablonuna göre 5xx oranı — yollar arasında fark yok")

# 3 — T2 gün × saat ısı haritası
gs = oku("t2_gun_saat_hata")
tarihler = sorted({r["tarih"] for r in gs})
m = [[float("nan")] * 24 for _ in tarihler]
for r in gs:
    m[tarihler.index(r["tarih"])][int(r["saat_tr"])] = 100 * float(r["hata_orani"])
fig, ax = plt.subplots(figsize=(9, 4.2))
im = ax.imshow(m, cmap="Blues", aspect="auto", vmin=0)
ax.set_yticks(range(len(tarihler)), [t[5:] for t in tarihler], fontsize=8)
ax.set_xticks(range(24)); ax.set_xlabel("saat (TR)"); ax.grid(False)
fig.colorbar(im, ax=ax, label="5xx oranı (%)")
kaydet(fig, "g3-gun-saat-hata", "T2 · Gün × saat 5xx oranı — her gün tek bir saatte patlama")

# 4 — patlama saatinde dakika dakika oran
dk = oku("t2_patlama_dakika")
fig, ax = plt.subplots(figsize=(8, 3.4))
ax.plot([int(r["dk"]) for r in dk], [100 * float(r["oran"]) for r in dk], color=MAVI, linewidth=2, marker="o", markersize=3)
ax.set_xlabel("dakika (en kötü saatin içinde)"); ax.set_ylabel("5xx oranı (%)"); ax.set_ylim(0, 100)
kaydet(fig, "g4-patlama-dakika", "Patlama ilk 10 dakikada %80 civarında, sonra taban seviyesine iniyor")

# 5 — 5 dk pencere oran dağılımı ve seçilen eşik
oran = [float(r["oran"]) for r in oku("t_pencere5_oran") if int(r["istek"]) >= 50]
fig, ax = plt.subplots(figsize=(8, 3.4))
ax.hist(oran, bins=90, color=MAVI, edgecolor="white", linewidth=0.5)
ax.set_yscale("log"); ax.axvline(0.18, color=METIN, linewidth=1.5, linestyle="--")
ax.text(0.185, ax.get_ylim()[1] * 0.3, "eşik 0,18", fontsize=9)
ax.set_xlabel("5 dk pencerede 5xx oranı"); ax.set_ylabel("pencere sayısı (log)")
kaydet(fig, "g5-esik-dagilim", f"Akış eşiği · {len(oran):,} pencerenin dağılımı".replace(",", "."))

# 6–7 — biçim/kodek: boyut ve sorgu süresi ayrı grafikler (tek eksen)
olc = list(csv.DictReader(open("/kit/kanit/olcumler.csv", encoding="utf-8")))
son = lambda o: {r["degisken"]: float(r["deger"]) for r in olc if r["olcum"] == o}
sure = defaultdict(list)
for r in olc:
    if r["olcum"] in ("bicim_sorgu_sure", "kodek_okuma_sure", "duckdb_sorgu_sure"):
        sure[(r["olcum"], r["degisken"])].append(float(r["deger"]))
boyut = son("bicim_boyut"); kodek = son("kodek_boyut")
if boyut and kodek:
    adlar = ["JSON (ham)", "Parquet snappy", "Parquet zstd", "Parquet gzip"]
    deger = [boyut["json_ham"], kodek["snappy"], kodek["zstd"], kodek["gzip"]]
    fig, ax = plt.subplots(figsize=(7, 3.2))
    ax.bar(adlar, deger, color=MAVI, width=0.6)
    for i, d in enumerate(deger):
        ax.text(i, d + 8, f"{d:.0f} MB", ha="center", fontsize=9)
    ax.set_ylabel("MB"); ax.grid(axis="x", visible=False)
    kaydet(fig, "g6-bicim-boyut", "Z2 · Aynı veri: depolama boyutu")
    # ortanca, son 3 tekrar (olcumler.csv ekleme ile büyür; en son çalıştırma esas)
    ort = lambda k: statistics.median(sure[k][-3:])
    adlar = ["Spark JSON", "Spark Parquet", "DuckDB Parquet"]
    deger = [ort(("bicim_sorgu_sure", "json")), ort(("bicim_sorgu_sure", "parquet_snappy"))]
    if ("duckdb_sorgu_sure", "q1_5xx_yol") in sure:
        deger.append(ort(("duckdb_sorgu_sure", "q1_5xx_yol")))
    fig, ax = plt.subplots(figsize=(7, 3.2))
    ax.bar(adlar[:len(deger)], deger, color=MAVI, width=0.6)
    for i, d in enumerate(deger):
        ax.text(i, d * 1.02, f"{d:.2f} s", ha="center", fontsize=9)
    ax.set_ylabel("s (3 tekrarın ortancası)"); ax.grid(axis="x", visible=False)
    kaydet(fig, "g7-bicim-sorgu", "Z2/Z5 · Aynı sorgu (5xx'leri yola göre say): süre")
