# -*- coding: utf-8 -*-
"""Akış hattının teslim garantisi ve watermark kaybını ölçer (akis_log.py çalışırken ya da durduktan sonra).

  docker compose exec spark spark-submit is/akis_kontrol.py --etiket ana [--asama yeniden_baslatma_sonrasi]

Ölçülenler:
  K1 kayıp/tekrar : Kafka'daki mesaj sayısı (bölüm başına son ofset − ilk ofset) ↔ bronz tablodaki satır sayısı ↔
                    bronzdaki farklı (bölüm, ofset) çifti. Eşitse: hiçbir mesaj kaybolmadı, hiçbiri iki kez yazılmadı.
  K2 watermark    : bronzdaki tekil olay (farklı olay_id) ↔ dakika_sayim toplamı. Fark = watermark'tan geç gelip
                    pencereye alınmayan olay (+ henüz kapanmamış son pencereler; onlar ayrıca sayılır).
"""
import argparse, sys
sys.path.insert(0, "/kit/is")
from pyspark.sql import SparkSession, functions as F
from olcum import kaydet

ap = argparse.ArgumentParser()
ap.add_argument("--etiket", default="ana")
ap.add_argument("--asama", default="son")
ap.add_argument("--konu", default="web-loglari")
a = ap.parse_args()
KOK = f"s3a://tablolar/akis_{a.etiket}"
spark = SparkSession.builder.appName(f"akis-kontrol-{a.etiket}").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

kafka = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:29092").option("subscribe", a.konu)
         .option("startingOffsets", "earliest").option("endingOffsets", "latest").load())
n_kafka = kafka.count()
bronz = spark.read.format("delta").load(f"{KOK}/bronz")
n_bronz = bronz.count()
n_ofset = bronz.select("kafka_bolum", "kafka_ofset").distinct().count()
n_tekil = bronz.select("olay_id").distinct().count()
veri = f"etiket={a.etiket}; konu {n_kafka} mesaj"
print(f"K1 Kafka mesajı {n_kafka} · bronz satırı {n_bronz} · bronzda farklı (bölüm,ofset) {n_ofset}")
print(f"   → kayıp {n_kafka - n_ofset} · çift yazılan {n_bronz - n_ofset}")
kaydet("akis_teslim", f"{a.asama}_kayip", 1, n_kafka - n_ofset, "mesaj", veri, f"bronz={n_bronz}")
kaydet("akis_teslim", f"{a.asama}_cift_yazim", 1, n_bronz - n_ofset, "mesaj", veri, f"bronz={n_bronz}")
kaydet("akis_tekrar", f"{a.asama}_uretici_tekrari", 1, n_bronz - n_tekil, "mesaj", veri,
       "aynı değer iki kez gönderilmiş (üreticinin %0,2 tekrarı) — ES/pencerelerde ayıklanır")

try:
    sayim = spark.read.format("delta").load(f"{KOK}/dakika_sayim")
    n_pencere = sayim.agg(F.sum("olay_sayisi")).first()[0] or 0
    son_kapanan = sayim.agg(F.max("pencere_bas")).first()[0]
    # Yalnızca kapanmış pencerelerin kapsadığı olaylar karşılaştırılır (açık pencereler henüz yazılmadı).
    tekil = bronz.withColumn("z", F.to_timestamp("olay_zamani")).dropDuplicates(["olay_id"])
    kapsam = tekil.filter(F.col("z") < F.expr(f"timestamp'{son_kapanan}' + INTERVAL 1 MINUTE")) if son_kapanan else tekil.limit(0)
    n_kapsam = kapsam.count()
    n_bos_zaman = tekil.filter(F.col("z").isNull()).count()
    fark = n_kapsam - n_pencere
    print(f"K2 kapanmış pencerelerin kapsadığı tekil olay {n_kapsam} · dakika_sayim toplamı {n_pencere} "
          f"→ watermark'ın dışarıda bıraktığı {fark} (%{100*fark/max(n_kapsam,1):.3f}); zamanı bozuk {n_bos_zaman}")
    kaydet("akis_watermark", f"{a.asama}_disarida_kalan", 1, fark, "olay", veri,
           f"kapsam={n_kapsam} pencere_toplami={n_pencere} son_kapanan={son_kapanan}")
    kaydet("akis_watermark", f"{a.asama}_disarida_kalan_orani", 1, fark / max(n_kapsam, 1), "oran", veri)
except Exception as e:                       # dakika_sayim henüz commit edilmediyse
    print(f"K2 atlandı: {type(e).__name__}: {str(e)[:120]}")
spark.stop()
