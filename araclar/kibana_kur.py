# -*- coding: utf-8 -*-
"""Kibana panosunu kod olarak kurar (Z9): 3 veri görünümü, 6 görselleştirme, 1 pano.

  docker compose --profile pano up -d
  docker compose exec araclar python araclar/kibana_kur.py        → http://localhost:5601/app/dashboards

Elle tıklanarak kurulan pano yeniden üretilemez; burada her nesnenin sabit kimliği var, komut tekrar
çalıştırılınca üzerine yazar (overwrite=true). Görselleştirmeler Kibana'nın "aggregation based" türü
(visState JSON'u ile tanımlanabilen, sürümler arası en kararlı biçim).
"""
import json, urllib.request

KIBANA = "http://kibana:5601"


def istek(yol, govde):
    r = urllib.request.Request(f"{KIBANA}{yol}", data=json.dumps(govde).encode(), method="POST",
                               headers={"Content-Type": "application/json", "kbn-xsrf": "true"})
    return json.load(urllib.request.urlopen(r, timeout=30))


GORUNUM = {"log-olaylar": ("dv-olaylar", "olay_zamani"), "log-uyari": ("dv-uyari", "pencere_bas"),
           "log-yol-gecikme": ("dv-gecikme", "pencere_bas")}
for indeks, (kimlik, zaman) in GORUNUM.items():
    istek("/api/data_views/data_view", {"override": True, "data_view": {
        "id": kimlik, "title": indeks, "name": indeks, "timeFieldName": zaman}})
    print(f"✓ veri görünümü {indeks}")


def vis(kimlik, baslik, gorunum, tur, aggs, params):
    return {"type": "visualization", "id": kimlik, "attributes": {
        "title": baslik,
        "visState": json.dumps({"title": baslik, "type": tur, "aggs": aggs, "params": params}),
        "uiStateJSON": "{}", "description": "",
        "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"},
                                                                  "filter": [], "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index"})}},
        "references": [{"name": "kibanaSavedObjectMeta.searchSourceJSON.index", "type": "index-pattern", "id": gorunum}]}


def tarih_ekseni(alan):
    return {"id": "2", "enabled": True, "type": "date_histogram", "schema": "segment",
            "params": {"field": alan, "interval": "auto", "min_doc_count": 1}}


def cizgi_params(tur="line"):
    return {"type": tur, "addTooltip": True, "addLegend": True, "legendPosition": "bottom",
            "seriesParams": [{"show": True, "type": tur, "mode": "normal", "data": {"id": "1"}, "valueAxis": "ValueAxis-1",
                              "drawLinesBetweenPoints": True, "showCircles": False, "lineWidth": 2}],
            "categoryAxes": [{"id": "CategoryAxis-1", "type": "category", "position": "bottom", "show": True,
                              "labels": {"show": True}, "scale": {"type": "linear"}}],
            "valueAxes": [{"id": "ValueAxis-1", "name": "LeftAxis-1", "type": "value", "position": "left", "show": True,
                           "labels": {"show": True}, "scale": {"type": "linear", "mode": "normal"}}],
            "grid": {"categoryLines": False, "valueAxis": "ValueAxis-1"}}


nesneler = [
    vis("v-istek", "İstek sayısı (dakikalık)", "dv-olaylar", "line",
        [{"id": "1", "enabled": True, "type": "count", "schema": "metric", "params": {}}, tarih_ekseni("olay_zamani")],
        cizgi_params()),
    vis("v-5xx-orani", "5 dk pencerede 5xx oranı (akış uyarısı)", "dv-uyari", "line",
        [{"id": "1", "enabled": True, "type": "max", "schema": "metric", "params": {"field": "hata_orani"}},
         tarih_ekseni("pencere_bas")], cizgi_params()),
    vis("v-uyarilar", "Eşiği aşan tamamlanmış pencereler", "dv-uyari", "metric",
        [{"id": "1", "enabled": True, "type": "count", "schema": "metric", "params": {"customLabel": "uyarı penceresi"}},
         {"id": "3", "enabled": True, "type": "filters", "schema": "group",
          "params": {"filters": [{"input": {"query": "esik_asildi:true", "language": "kuery"}, "label": "eşik aşıldı"}]}}],
        {"addTooltip": True, "addLegend": False, "type": "metric",
         "metric": {"colorSchema": "Green to Red", "useRanges": False, "style": {"fontSize": 48}}}),
    vis("v-durum", "Durum kodu dağılımı", "dv-olaylar", "pie",
        [{"id": "1", "enabled": True, "type": "count", "schema": "metric", "params": {}},
         {"id": "2", "enabled": True, "type": "terms", "schema": "segment",
          "params": {"field": "durum", "size": 8, "order": "desc", "orderBy": "1"}}],
        {"type": "pie", "addTooltip": True, "addLegend": True, "legendPosition": "right", "isDonut": True,
         "labels": {"show": True, "values": True, "last_level": True, "truncate": 100}}),
    vis("v-yavas-yol", "En yavaş yollar (p95 ms, en yüksek)", "dv-gecikme", "table",
        [{"id": "1", "enabled": True, "type": "max", "schema": "metric", "params": {"field": "p95_ms", "customLabel": "en yüksek p95 (ms)"}},
         {"id": "3", "enabled": True, "type": "sum", "schema": "metric", "params": {"field": "istek", "customLabel": "istek"}},
         {"id": "2", "enabled": True, "type": "terms", "schema": "bucket",
          "params": {"field": "yol_sablon", "size": 10, "order": "desc", "orderBy": "1"}}],
        {"perPage": 10, "showPartialRows": False, "showMetricsAtAllLevels": False, "showTotal": False}),
    vis("v-bot", "En çok istek atan ajanlar", "dv-olaylar", "table",
        [{"id": "1", "enabled": True, "type": "count", "schema": "metric", "params": {}},
         {"id": "2", "enabled": True, "type": "terms", "schema": "bucket",
          "params": {"field": "ajan.ham", "size": 10, "order": "desc", "orderBy": "1"}}],
        {"perPage": 10, "showPartialRows": False, "showMetricsAtAllLevels": False, "showTotal": False}),
]
yer = [(0, 0, 32, 12), (32, 0, 16, 12), (0, 12, 24, 14), (24, 12, 24, 14), (0, 26, 24, 14), (24, 26, 24, 14)]
paneller = [{"panelIndex": str(i), "gridData": {"x": x, "y": y, "w": w, "h": h, "i": str(i)}, "version": "8.15.3",
             "type": "visualization", "panelRefName": f"panel_{i}", "embeddableConfig": {}}
            for i, (x, y, w, h) in enumerate(yer)]
nesneler.append({"type": "dashboard", "id": "pano-web-log", "attributes": {
    "title": "Web log — canlı izleme (BSM461 Şablon 1)", "description": "akis_log.py çıktıları",
    "panelsJSON": json.dumps(paneller), "timeRestore": True, "timeFrom": "now-30m", "timeTo": "now",
    "refreshInterval": {"pause": False, "value": 10000},
    "optionsJSON": json.dumps({"useMargins": True, "hidePanelTitles": False}),
    "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"}, "filter": []})}},
    "references": [{"name": f"panel_{i}", "type": "visualization", "id": n["id"]} for i, n in enumerate(nesneler)]})

# _bulk_create yerine import: ndjson + overwrite (8.x'te kararlı yol)
sinir = "----bsm461"
ndjson = "\n".join(json.dumps(n, ensure_ascii=False) for n in nesneler)
govde = (f"--{sinir}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"pano.ndjson\"\r\n"
         f"Content-Type: application/ndjson\r\n\r\n{ndjson}\r\n--{sinir}--\r\n").encode("utf-8")
r = urllib.request.Request(f"{KIBANA}/api/saved_objects/_import?overwrite=true", data=govde, method="POST",
                           headers={"Content-Type": f"multipart/form-data; boundary={sinir}", "kbn-xsrf": "true"})
cevap = json.load(urllib.request.urlopen(r, timeout=60))
if not cevap.get("success"):
    raise SystemExit(f"içe aktarma hatası: {json.dumps(cevap.get('errors'), ensure_ascii=False)[:600]}")
print(f"✓ {cevap['successCount']} nesne içe aktarıldı → http://localhost:5601/app/dashboards#/view/pano-web-log")
