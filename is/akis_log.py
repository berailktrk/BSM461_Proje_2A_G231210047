# -*- coding: utf-8 -*-
"""AKIŞ HATTI (Z8) — Kafka 'web-loglari' → Spark Structured Streaming → Delta (S3) + Elasticsearch.

  docker compose exec spark spark-submit is/akis_log.py [--esik 0.12] [--watermark "3 minutes"] [--etiket deneme1]

Beş sorgu, tek uygulama:
  1. bronz        : her olay olduğu gibi Delta'ya (s3a://tablolar/log_bronz). Watermark YOK → geç olay da kaybolmaz.
                    Teslim: Kafka ofseti checkpoint'te + Delta'nın atomik commit'i = tam bir kez (H11 kutusu).
  2. es_olay      : aranabilir olsun diye ES'e yazılır. ES'te _id = olay_id (değerin SHA-256'sı) → üreticinin
                    iki kez gönderdiği olay da, yeniden başlatmada tekrar işlenen batch de tek belge kalır
                    (idempotent yazma). Bu yüzden burada durumlu tekilleştirme YOK.
  3. uyari        : AKIŞ SORUSU 1 — son 5 dakikada 5xx oranı eşiği aştı mı? (5 dk pencere, 30 s kayma)
  4. yavas_yol    : AKIŞ SORUSU 2 — her dakikanın en yavaş yolları (p95 süre)
  5. dakika_sayim : dakikalık tekil olay sayısı, append kipiyle Delta'ya → watermark deneyinin ölçüsü
Çıktı kipi: 3 ve 4 'update' (her tetiklemede güncel değer → 5 s uyarı sınırı), 5 'append' (yalnızca kesinleşen pencere).

Sürüm 2 değişiklikleri (ölçüm: kanit/akis-ilerleme-v1-*.jsonl ↔ akis-ilerleme-ana.jsonl):
  · Tekilleştirme yalnızca 5'te. Sürüm 1'de 2–5'in hepsi dropDuplicatesWithinWatermark kullanıyordu → her sorgu
    ~1 M satırlık ayrı durum tuttu, tetikleme 5–15 s sürdü. Oran ve p95 için %0,2 tekrarın etkisi ihmal edilir.
  · Uyarı yalnızca TAMAMLANMIŞ pencerede: update kipi pencereyi daha ilk saniyelerinde gösterir; 01:40'taki tek
    dakikalık mini patlama (%23) yarım pencerede eşiği aştı (yanlış alarm, kanit/akis-konsol-v1-*.log).
    Tamam = pencerede görülen en son olay, pencere sonuna 1 s'den yakın (olay zamanı pencereyi geçti).
"""
import argparse, calendar, json, sys, time, urllib.request
sys.path.insert(0, "/kit/is")
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--esik", type=float, default=0.18,
                help="5 dk 5xx oranı eşiği — analiz/esik_analizi.py: 14/14 gün yakalandı, geçmişte 0 yanlış alarm")
ap.add_argument("--watermark", default="3 minutes")
ap.add_argument("--tetik", default="5 seconds", help="uyarı süresi 5 s → tetikleme aralığı 5 s")
ap.add_argument("--etiket", default="ana", help="checkpoint ve çıktı yollarını deneyler arasında ayırır")
ap.add_argument("--es", default="http://elasticsearch:9200")
ap.add_argument("--es-kapali", action="store_true", help="ES açık değilse yalnızca Delta'ya yaz")
a = ap.parse_args()

KONU = "web-loglari"
KOK = f"s3a://tablolar/akis_{a.etiket}"
CKPT = f"s3a://islenmis/_checkpoint/akis_{a.etiket}"
SEMA = "olay_zamani STRING, ip STRING, yontem STRING, yol STRING, durum INT, bayt LONG, sure_ms DOUBLE, ajan STRING"

spark = SparkSession.builder.appName(f"akis-log-{a.etiket}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.shuffle.partitions", "6")       # konu bölüm sayısıyla aynı (README §Z8)

# startingOffsets=earliest: ilk başlatmada konudaki her şey işlenir; sonraki başlatmalarda checkpoint'teki
# ofset kullanılır (bu seçenek yalnızca checkpoint yokken geçerlidir).
ham = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", KONU)
       .option("startingOffsets", "earliest")
       .option("maxOffsetsPerTrigger", 200000)
       .load())

olay = (ham.select(F.col("value").cast("string").alias("deger"),
                   F.col("partition").alias("kafka_bolum"), F.col("offset").alias("kafka_ofset"),
                   F.col("timestamp").alias("kafka_zamani"))
        .withColumn("o", F.from_json("deger", SEMA))
        .select("o.*", "deger", "kafka_bolum", "kafka_ofset", "kafka_zamani")
        .withColumn("zaman", F.to_timestamp("olay_zamani"))
        .withColumn("olay_id", F.sha2("deger", 256))
        .withColumn("yol_sablon", F.regexp_replace(F.regexp_replace("yol", r"^/urun/\d+$", "/urun/{id}"),
                                                   r"^/api/stok/\d+$", "/api/stok/{id}")))


# ── yardımcı: ES toplu yazma (yalnızca standart kütüphane; sonuçlar küçük) ─────────────────
def es_bulk(indeks, belgeler):
    if a.es_kapali or not belgeler:
        return
    satirlar = []
    for b in belgeler:
        satirlar.append(json.dumps({"index": {"_index": indeks, "_id": b.pop("_id")}}))
        satirlar.append(json.dumps(b, ensure_ascii=False, default=str))
    istek = urllib.request.Request(f"{a.es}/_bulk", data=("\n".join(satirlar) + "\n").encode("utf-8"),
                                   headers={"Content-Type": "application/x-ndjson"})
    cevap = json.loads(urllib.request.urlopen(istek, timeout=30).read())
    if cevap.get("errors"):
        hatali = [i for i in cevap["items"] if i["index"].get("error")][:2]
        raise RuntimeError(f"ES bulk hatası: {hatali}")


# ── 1. bronz: kayıpsız ham arşiv ──────────────────────────────────────────────
q_bronz = (olay.drop("o").writeStream.format("delta").outputMode("append")
           .option("checkpointLocation", f"{CKPT}/bronz")
           .trigger(processingTime="30 seconds")
           .queryName("bronz").start(f"{KOK}/bronz"))

# ── 2. es_olay: aranabilir (idempotent _id) ──────────────────────────────────────────
izli = olay.withWatermark("zaman", a.watermark)
tekil = izli.dropDuplicatesWithinWatermark(["olay_id"])          # yalnızca dakika_sayim kullanır


def es_olay_yaz(df, batch_id):
    # KVKK: ES'e ham IP gitmez; /24 ağına kırpılır (operasyon için yeterli, kişiyi tek başına göstermez).
    belgeler = [{"_id": r["olay_id"], "olay_zamani": r["olay_zamani"], "ip_ag": r["ip_ag"], "yontem": r["yontem"],
                 "yol": r["yol"], "yol_sablon": r["yol_sablon"], "durum": r["durum"], "bayt": r["bayt"],
                 "sure_ms": r["sure_ms"], "ajan": r["ajan"]}
                for r in df.withColumn("ip_ag", F.regexp_replace("ip", r"\.\d+$", ".0/24")).collect()]
    es_bulk("log-olaylar", belgeler)


q_es = (olay.writeStream.foreachBatch(es_olay_yaz).outputMode("append")
        .option("checkpointLocation", f"{CKPT}/es_olay")
        .trigger(processingTime=a.tetik).queryName("es_olay").start())

# ── 3. uyari: 5 dk kayan pencerede 5xx oranı ──────────────────────────────────────
uyari = (izli.groupBy(F.window("zaman", "5 minutes", "30 seconds"))
         .agg(F.count("*").alias("istek"), F.sum((F.col("durum") >= 500).cast("int")).alias("hata_5xx"),
              F.max("zaman").alias("son_olay"))
         .withColumn("hata_orani", F.col("hata_5xx") / F.col("istek")))


def uyari_yaz(df, batch_id):
    simdi = time.time()
    satirlar = df.collect()
    belgeler = []
    for r in satirlar:
        bas = r["window"]["start"]
        tamam = (r["window"]["end"] - r["son_olay"]).total_seconds() <= 1
        asti = tamam and r["hata_orani"] > a.esik and r["istek"] >= 50     # az istekli pencerede oran anlamsız
        belgeler.append({"_id": bas.isoformat(), "pencere_bas": bas.isoformat(), "pencere_bit": r["window"]["end"].isoformat(),
                         "istek": r["istek"], "hata_5xx": r["hata_5xx"], "hata_orani": r["hata_orani"],
                         "esik": a.esik, "tamam": tamam, "esik_asildi": asti, "guncelleme": simdi * 1000})
        if asti:
            # uyarı gecikmesi = uyarının basıldığı duvar saati − pencerenin bitişi (olay zamanı ≈ üretim anı; oturum saati UTC)
            gecikme = simdi - calendar.timegm(r["window"]["end"].timetuple())
            print(f"🔴 UYARI batch={batch_id} pencere {bas:%H:%M:%S}–{r['window']['end']:%H:%M:%S} "
                  f"5xx oranı {r['hata_orani']:.3f} > {a.esik} ({r['hata_5xx']}/{r['istek']}) "
                  f"basıldı {time.strftime('%H:%M:%S', time.gmtime(simdi))} gecikme_s={gecikme:.1f}", flush=True)
    es_bulk("log-uyari", belgeler)


q_uyari = (uyari.writeStream.foreachBatch(uyari_yaz).outputMode("update")
           .option("checkpointLocation", f"{CKPT}/uyari")
           .trigger(processingTime=a.tetik).queryName("uyari").start())

# ── 4. yavas_yol: dakikalık p95 süre ───────────────────────────────────────────────
yavas = (izli.filter(F.col("sure_ms").isNotNull())
         .groupBy(F.window("zaman", "1 minute"), "yol_sablon")
         .agg(F.count("*").alias("istek"), F.expr("percentile_approx(sure_ms, 0.95)").alias("p95_ms"),
              F.avg("sure_ms").alias("ort_ms")))


def yavas_yaz(df, batch_id):
    belgeler = [{"_id": f"{r['window']['start'].isoformat()}|{r['yol_sablon']}",
                 "pencere_bas": r["window"]["start"].isoformat(), "yol_sablon": r["yol_sablon"],
                 "istek": r["istek"], "p95_ms": r["p95_ms"], "ort_ms": r["ort_ms"]} for r in df.collect()]
    es_bulk("log-yol-gecikme", belgeler)


q_yavas = (yavas.writeStream.foreachBatch(yavas_yaz).outputMode("update")
           .option("checkpointLocation", f"{CKPT}/yavas_yol")
           .trigger(processingTime=a.tetik).queryName("yavas_yol").start())

# ── 5. dakika_sayim: kesinleşen pencereler (watermark deneyi) ─────────────────────────
sayim = tekil.groupBy(F.window("zaman", "1 minute")).agg(F.count("*").alias("olay_sayisi"))
q_sayim = (sayim.select(F.col("window.start").alias("pencere_bas"), "olay_sayisi")
           .writeStream.format("delta").outputMode("append")
           .option("checkpointLocation", f"{CKPT}/dakika_sayim")
           .trigger(processingTime="30 seconds").queryName("dakika_sayim").start(f"{KOK}/dakika_sayim"))

# ── ilerleme günlüğü: tetikleme süreleri (uyarı gecikmesinin ölçüsü) ─────────────────────
ilerleme = open(f"/kit/kanit/akis-ilerleme-{a.etiket}.jsonl", "a", encoding="utf-8")
gorulen = {}
try:
    while any(q.isActive for q in spark.streams.active):
        for q in spark.streams.active:
            p = q.lastProgress
            if p and gorulen.get(q.name) != p["batchId"]:
                gorulen[q.name] = p["batchId"]
                ilerleme.write(json.dumps({"sorgu": q.name, "batch": p["batchId"], "zaman": p["timestamp"],
                                           "girdi": p["numInputRows"], "sure_ms": p["durationMs"],
                                           "watermark": p.get("eventTime", {}).get("watermark"),
                                           "durum_satir": [s.get("numRowsTotal") for s in p.get("stateOperators", [])],
                                           "gec_atilan": [s.get("numRowsDroppedByWatermark") for s in p.get("stateOperators", [])]},
                                          ensure_ascii=False) + "\n")
                ilerleme.flush()
        time.sleep(2)
except KeyboardInterrupt:
    pass
finally:
    for q in spark.streams.active:
        q.stop()
    ilerleme.close()
