# -*- coding: utf-8 -*-
"""Z6/Z9 — Elasticsearch'te bir arama, bir toplama ve panonun sorgusu; sonuç + gecikme dağılımı (p50/p99).
  docker compose exec araclar python analiz/es_sorgular.py [--tekrar 200]
Akış işi log-olaylar'ı doldurduktan sonra çalıştırılır. Kartın servis sorgusu sınırı: p99 ≤ 2000 ms.
Gecikme istemci tarafında ölçülür (ağ + ES); ES'in kendi 'took' değeri de yazılır. 5 ısınma sorgusu sayılmaz.
Sonuç örnekleri kanit/es-sorgular.txt'ye, dağılım kanit/olcumler.csv'ye.
"""
import argparse, json, sys, time
sys.path.insert(0, "/kit/araclar"); sys.path.insert(0, "/kit/is")
from elasticsearch import Elasticsearch
from ortak import ES_ADRES
from olcum import kaydet

ap = argparse.ArgumentParser()
ap.add_argument("--tekrar", type=int, default=200)
a = ap.parse_args()
es = Elasticsearch(ES_ADRES, request_timeout=30)
belge = es.count(index="log-olaylar")["count"]

SORGULAR = {
    # arama: tam metin (ajan text alanı) + yol hiyerarşisi (yol.parca: "/urun/34" → "/urun" belirteci)
    "arama_bot_urun": {"size": 3, "track_total_hits": True, "_source": ["olay_zamani", "yol", "ajan", "durum"],
                       "query": {"bool": {"must": [{"match": {"ajan": "googlebot"}}],
                                          "filter": [{"term": {"yol.parca": "/urun"}}]}}},
    # toplama: 5xx veren isteklerin yol şablonuna göre sayısı ve ortalama süresi
    "toplama_5xx_yol": {"size": 0, "query": {"range": {"durum": {"gte": 500}}},
                        "aggs": {"yol": {"terms": {"field": "yol_sablon", "size": 5},
                                         "aggs": {"ort_ms": {"avg": {"field": "sure_ms"}}}}}},
    # pano sorgusu: son 30 dakikanın dakikalık istek sayısı (Kibana "İstek sayısı" paneliyle aynı desen)
    "pano_dakikalik": {"size": 0, "query": {"range": {"olay_zamani": {"gte": "now-30m"}}},
                       "aggs": {"dk": {"date_histogram": {"field": "olay_zamani", "fixed_interval": "1m"}}}},
}


def yuzdelik(x, p):
    x = sorted(x)
    return x[min(len(x) - 1, int(p * len(x)))]


with open("/kit/kanit/es-sorgular.txt", "w", encoding="utf-8") as cikti:
    cikti.write(f"log-olaylar belge sayısı: {belge}  ·  tekrar {a.tekrar} (+5 ısınma)\n\n")
    for ad, govde in SORGULAR.items():
        for _ in range(5):
            es.search(index="log-olaylar", body=govde)
        sure, took = [], []
        for _ in range(a.tekrar):
            t = time.perf_counter()
            r = es.search(index="log-olaylar", body=govde)
            sure.append((time.perf_counter() - t) * 1000); took.append(r["took"])
        ozet = {"hits": r["hits"]["total"]["value"], "aggs": r.get("aggregations"),
                "ornek": [h["_source"] for h in r["hits"]["hits"]]}
        satir = (f"{ad}: p50 {yuzdelik(sure, .5):.1f} ms · p99 {yuzdelik(sure, .99):.1f} ms · "
                 f"max {max(sure):.1f} ms · ES took p99 {yuzdelik(took, .99)} ms")
        print(satir)
        cikti.write(f"## {ad}\nsorgu: {json.dumps(govde, ensure_ascii=False)}\n{satir}\n"
                    f"sonuç: {json.dumps(ozet, ensure_ascii=False, default=str)[:1500]}\n\n")
        for p in (.5, .99):
            kaydet("es_sorgu_ms", f"{ad}_p{int(p * 100)}", a.tekrar, yuzdelik(sure, p), "ms",
                   f"log-olaylar {belge} belge", "istemci tarafı; 5 ısınma hariç")
print("→ kanit/es-sorgular.txt")
