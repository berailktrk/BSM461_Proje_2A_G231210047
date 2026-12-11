# -*- coding: utf-8 -*-
"""Patlama ölçümü: konsoldaki UYARI satırlarından pencere başına İLK uyarı gecikmesi + grafik.

  python analiz/patlama_uyari.py [kanit/akis-konsol-patlama.log]

update kipinde aynı pencere geç olaylarla güncellendikçe yeniden basılır; uyarının değeri ilk basılışıdır.
Çıktı: kanit/patlama-uyari.txt, kanit/olcumler.csv (uyari_ilk_gecikme_s), analiz/grafikler/g8-patlama-uyari.png
"""
import re, sys, time
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

kaynak = Path(sys.argv[1] if len(sys.argv) > 1 else "kanit/akis-konsol-patlama.log")
desen = re.compile(r"UYARI batch=(\d+) pencere (\S+)–(\S+) 5xx oranı ([\d.]+) > [\d.]+ \((\d+)/(\d+)\) "
                   r"basıldı (\S+) gecikme_s=([\d.]+)")
ilk, son, toplam = {}, {}, 0
for s in kaynak.read_text(encoding="utf-8").splitlines():
    m = desen.search(s)
    if not m:
        continue
    toplam += 1
    b, bit, oran, istek, gec = m[2], m[3], float(m[4]), int(m[6]), float(m[8])
    ilk.setdefault(b, (bit, oran, istek, m[7], gec))
    son[b] = oran
assert ilk, "UYARI satırı yok"


def yuzdelik(x, p):  # en yakın sıra
    x = sorted(x)
    return x[min(len(x) - 1, max(0, round(p * len(x) + 0.5) - 1))]


gec = [v[4] for v in ilk.values()]
ozet = {"p50": yuzdelik(gec, .5), "p95": yuzdelik(gec, .95), "max": max(gec)}
satirlar = [f"kaynak {kaynak} · UYARI satırı {toplam} · farklı pencere {len(ilk)}",
            "pencere            ilk oran  istek      ilk basılış  gecikme_s (pencere sonundan)"]
satirlar += [f"{b}–{v[0]}  {v[1]:.3f}  {v[2]:>9}  {v[3]}  {v[4]:.1f}" for b, v in sorted(ilk.items())]
satirlar.append(f"ilk uyarı gecikmesi: p50 {ozet['p50']:.1f} s · p95 {ozet['p95']:.1f} s · max {ozet['max']:.1f} s")
Path("kanit/patlama-uyari.txt").write_text("\n".join(satirlar) + "\n", encoding="utf-8")
print("\n".join(satirlar[-1:]))

an = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
with open("kanit/olcumler.csv", "a", encoding="utf-8") as f:
    for k, v in ozet.items():
        f.write(f"{an},uyari_ilk_gecikme_s,patlama_{k},1,{v:.1f},s,{len(ilk)} pencere / {toplam} uyarı satırı,"
                f"docker 24 cpu / 15.5 GB,pencere sonundan ilk basılışa\n")

# grafik: pencere bitişine göre ilk oran (üst) ve ilk uyarı gecikmesi (alt)
x = sorted(ilk)
etiket = [ilk[b][0][:5] if i % 3 == 0 else "" for i, b in enumerate(x)]
renk = ["#9aa3ad" if i == 0 else "#2f6db5" for i in range(len(x))]  # ilk: akış başlangıcı penceresi (§8.5)
fig, (u, a) = plt.subplots(2, 1, figsize=(10, 5.4), sharex=True, gridspec_kw={"height_ratios": [3, 2]})
u.bar(range(len(x)), [ilk[b][1] for b in x], color=renk, width=0.8)
u.axhline(0.18, color="#555", ls="--", lw=1)
u.text(-0.6, 0.12, "eşik 0,18", ha="left", fontsize=9, color="#555")
u.set_ylabel("5xx oranı (ilk uyarıda)")
u.set_title("Canlı patlama 2026-12-08: eşiği aşan 5 dk pencereler (UTC, pencere bitişi)")
a.bar(range(len(x)), [ilk[b][4] for b in x], color="#c2582f", width=0.8)
a.axhline(5, color="#555", ls="--", lw=1)
a.text(-0.6, 5.2, "kart 5 s", ha="left", fontsize=9, color="#555")
a.set_ylabel("ilk uyarı gecikmesi (s)")
a.set_xticks(range(len(x)), etiket, fontsize=8)
for ax in (u, a):
    ax.spines[["top", "right"]].set_visible(False)
fig.tight_layout()
fig.savefig("analiz/grafikler/g8-patlama-uyari.png", dpi=150)
