# -*- coding: utf-8 -*-
"""TOPLU SORULAR (Z5, Z10) — Delta tablosu üzerinde iki toplu soru; explain() ve sonuç CSV'leri.

  docker compose exec spark spark-submit is/sorgular_log.py

T1 (desen/eğilim): Günün saatine göre trafik nasıl değişiyor, bunun ne kadarı bot?
T2 (sıralama):     En çok 5xx hata üreten yollar hangileri; hata günün hangi saatinde patlıyor?
Sonuçlar küçüktür (24 satır, ~15 satır, 14×24 satır) → analiz/veri/*.csv, grafikler analiz/grafikler.py'de.
"""
import csv, os, sys, time
sys.path.insert(0, "/kit/is")
from pyspark.sql import SparkSession, Window, functions as F
from olcum import kaydet, explain_kaydet

TABLO = "s3a://tablolar/log"
CIKTI = "/kit/analiz/veri"
os.makedirs(CIKTI, exist_ok=True)

spark = SparkSession.builder.appName("sorgular-log").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
log = spark.read.format("delta").load(TABLO)
gun_sayisi = log.select(F.countDistinct("tarih")).first()[0]


def yaz(df, ad):
    satirlar = df.collect()
    with open(f"{CIKTI}/{ad}.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(df.columns)
        w.writerows([list(r) for r in satirlar])
    return satirlar


# Bot tanımı: ajan bir tarayıcı/bot imzası taşıyor YA DA istek veri merkezi IP'sinden geliyor.
bot = F.col("ajan_bot") | (F.col("kurum_turu") == "veri-merkezi")

# ── T1: saatlik trafik deseni ve bot oranı ───────────────────────────────────
t1 = (log.groupBy("saat_tr")
      .agg(F.count("*").alias("istek"),
           F.sum(bot.cast("int")).alias("bot_istek"),
           F.sum(F.col("ajan_bot").cast("int")).alias("ajan_bot_istek"))
      .withColumn("gunluk_ort_istek", F.round(F.col("istek") / gun_sayisi, 1))
      .withColumn("bot_orani", F.round(F.col("bot_istek") / F.col("istek"), 4))
      .orderBy("saat_tr"))
explain_kaydet(t1, "explain-2-t1-saatlik.txt", "T1: saatlik trafik deseni ve bot oranı")

# ── T2: en çok 5xx üreten yollar + hata patlaması saati ──────────────────────
# Filtre ham sütun üzerinde (durum >= 500) → Parquet okuyucusuna itilir (PushedFilters).
hatalar = log.filter(F.col("durum") >= 500)
t2 = (log.groupBy("yol_sablon")
      .agg(F.count("*").alias("istek"), F.sum((F.col("durum") >= 500).cast("int")).alias("hata_5xx"))
      .withColumn("hata_orani", F.round(F.col("hata_5xx") / F.col("istek"), 4))
      .orderBy(F.desc("hata_5xx")))
t2_saat = (hatalar.groupBy("tarih", "saat_tr").count().withColumnRenamed("count", "hata_5xx")
           .join(log.groupBy("tarih", "saat_tr").count().withColumnRenamed("count", "istek"), ["tarih", "saat_tr"])
           .withColumn("hata_orani", F.round(F.col("hata_5xx") / F.col("istek"), 4))
           .orderBy("tarih", "saat_tr"))
explain_kaydet(hatalar.groupBy("yol_sablon").count().orderBy(F.desc("count")),
               "explain-3-t2-hata-yollari.txt", "T2: 5xx veren istekleri yola göre say, çoktan aza sırala")

for ad, df in [("t1_saatlik_trafik", t1), ("t2_hata_yollari", t2), ("t2_gun_saat_hata", t2_saat)]:
    t0 = time.time()
    satirlar = yaz(df, ad)
    kaydet("toplu_sorgu_sure", ad, 1, time.time() - t0, "s", f"Delta, {gun_sayisi} gün",
           "ilk çalıştırma (ısınma dahil); tekrarlı ölçüm is/perf_log.py'de")
    print(f"\n{ad}  ({len(satirlar)} satır)")
    for r in satirlar[:8]:
        print("  ", r.asDict())

# Gün başına en kötü saat: hata patlaması her gün aynı saatte mi?
en_kotu = (t2_saat.withColumn("sira", F.row_number().over(Window.partitionBy("tarih").orderBy(F.desc("hata_orani"))))
           .filter("sira = 1").drop("sira").orderBy("tarih"))
print("\nHer günün en yüksek 5xx oranlı saati (TR saati):")
for r in yaz(en_kotu, "t2_gun_en_kotu_saat"):
    print(f"   {r['tarih']}  saat {r['saat_tr']:02d}  oran {r['hata_orani']:.3f}  ({r['hata_5xx']}/{r['istek']})")

# ── Akış eşiğinin dayanağı: geçmişteki 5 dk'lık pencerelerde 5xx oranı dağılımı (akışla aynı pencere) ───
pencere5 = (log.groupBy(F.window("zaman", "5 minutes", "30 seconds"))
            .agg(F.count("*").alias("istek"), F.sum((F.col("durum") >= 500).cast("int")).alias("hata"))
            .withColumn("oran", F.col("hata") / F.col("istek")))
yuzde = pencere5.select(F.expr("percentile_approx(oran, array(0.5, 0.9, 0.95, 0.99, 0.999))").alias("p"),
                        F.max("oran").alias("en_yuksek"), F.count("*").alias("pencere")).first()
with open(f"{CIKTI}/t_esik_dagilim.csv", "w", encoding="utf-8") as f:
    f.write("p50,p90,p95,p99,p999,en_yuksek,pencere\n" + ",".join(str(x) for x in list(yuzde["p"]) + [yuzde["en_yuksek"], yuzde["pencere"]]) + "\n")
print("\n5 dk pencere 5xx oranı: p50 %.3f p90 %.3f p95 %.3f p99 %.3f p99.9 %.3f en yüksek %.3f (%d pencere)"
      % (*yuzde["p"], yuzde["en_yuksek"], yuzde["pencere"]))
yaz(pencere5.select(F.col("window.start").alias("pencere_bas"), "istek", "hata", "oran").orderBy("pencere_bas"),
    "t_pencere5_oran")

# Patlama kaç dakika sürüyor? Her günün en kötü saatinde dakika dakika 5xx oranı.
dakika = (log.withColumn("dk", F.minute("zaman")).join(F.broadcast(en_kotu.select("tarih", "saat_tr")), ["tarih", "saat_tr"])
          .groupBy("dk").agg(F.count("*").alias("istek"), F.sum((F.col("durum") >= 500).cast("int")).alias("hata"))
          .withColumn("oran", F.round(F.col("hata") / F.col("istek"), 4)).orderBy("dk"))
yaz(dakika, "t2_patlama_dakika")
# Spark UI ekran görüntüsü için arayüzü açık tut: docker compose exec -e BEKLE=180 spark spark-submit ...
time.sleep(int(os.environ.get("BEKLE", "0")))
spark.stop()
