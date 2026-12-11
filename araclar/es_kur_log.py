# -*- coding: utf-8 -*-
"""Elasticsearch indekslerini kurar (Z9). Akış işinden ÖNCE bir kez çalıştırın:

  docker compose --profile arama --profile pano up -d
  docker compose exec araclar python araclar/es_kur_log.py [--sil]

Eşleme (mapping) kararları README §Z9'da. Kısaca:
  · dynamic: strict → beklenmeyen alan gelirse yazma hata verir; şema sessizce şişmez (kirli kayıt koruması)
  · yol: keyword (tam eşleşme, toplama) + yol.parca (path_hierarchy: "/api/stok/12" → "/api", "/api/stok", ...)
  · ajan: text (arama) + ajan.ham keyword (toplama)
  · ip_ag: keyword — ham IP indekslenmez (KVKK, README §Z10)
  · tek düğüm: 1 parça, 0 kopya (kit sadeleştirmesi; üretimde ≥1 kopya)
"""
import argparse, sys
sys.path.insert(0, "/kit/araclar")
from elasticsearch import Elasticsearch
from ortak import ES_ADRES

ap = argparse.ArgumentParser()
ap.add_argument("--sil", action="store_true", help="var olan indeksleri silip yeniden kur")
a = ap.parse_args()
es = Elasticsearch(ES_ADRES, request_timeout=30)

TEK_DUGUM = {"number_of_shards": 1, "number_of_replicas": 0}
INDEKSLER = {
    "log-olaylar": {
        "settings": {**TEK_DUGUM, "refresh_interval": "1s",
                     "analysis": {"tokenizer": {"yol_hiyerarsi": {"type": "path_hierarchy", "delimiter": "/"}},
                                  "analyzer": {"yol_analiz": {"type": "custom", "tokenizer": "yol_hiyerarsi"}}}},
        "mappings": {"dynamic": "strict", "properties": {
            "olay_zamani": {"type": "date"}, "ip_ag": {"type": "keyword"}, "yontem": {"type": "keyword"},
            "yol": {"type": "keyword", "fields": {"parca": {"type": "text", "analyzer": "yol_analiz"}}},
            "yol_sablon": {"type": "keyword"}, "durum": {"type": "short"}, "bayt": {"type": "long"},
            "sure_ms": {"type": "float"},
            "ajan": {"type": "text", "fields": {"ham": {"type": "keyword"}}}}}},
    "log-uyari": {
        "settings": TEK_DUGUM,
        "mappings": {"dynamic": "strict", "properties": {
            "pencere_bas": {"type": "date"}, "pencere_bit": {"type": "date"}, "istek": {"type": "long"},
            "hata_5xx": {"type": "long"}, "hata_orani": {"type": "float"}, "esik": {"type": "float"},
            "tamam": {"type": "boolean"}, "esik_asildi": {"type": "boolean"}, "guncelleme": {"type": "date", "format": "epoch_millis"}}}},
    "log-yol-gecikme": {
        "settings": TEK_DUGUM,
        "mappings": {"dynamic": "strict", "properties": {
            "pencere_bas": {"type": "date"}, "yol_sablon": {"type": "keyword"}, "istek": {"type": "long"},
            "p95_ms": {"type": "float"}, "ort_ms": {"type": "float"}}}},
}

for ad, govde in INDEKSLER.items():
    if es.indices.exists(index=ad):
        if not a.sil:
            print(f"= {ad} zaten var (yeniden kurmak için --sil)")
            continue
        es.indices.delete(index=ad)
    es.indices.create(index=ad, **govde)
    print(f"✓ {ad} kuruldu")
