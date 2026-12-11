# -*- coding: utf-8 -*-
"""Yarıda kesme deneyi için büyük bir üzerine yazma (overwrite) işi. testler/kesme_deneyi.sh çalıştırır.

  spark-submit is/kesme_yaz.py --hedef delta|parquet [--kat 6]

Temiz tabloyu --kat kez çoğaltıp (kopya numarası sütunuyla) hedefe yazar: yazma onlarca saniye sürsün ki
kesmeye fırsat olsun (yönerge Adım 10.4: küçük veride yazma bir saniyede biter).
"""
import argparse
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--hedef", required=True, choices=["delta", "parquet"])
ap.add_argument("--kat", type=int, default=6)
ap.add_argument("--surum", type=int, default=1, help="bu yazmanın kimliği (tabloya sütun olarak girer)")
a = ap.parse_args()

spark = SparkSession.builder.appName(f"kesme-{a.hedef}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
log = spark.read.format("delta").load("s3a://tablolar/log")
buyuk = (log.crossJoin(spark.range(a.kat).withColumnRenamed("id", "kopya"))
         .withColumn("yazma_surumu", F.lit(a.surum))
         .repartition(48))                                # çok dosya → yazma uzun sürer, kesme penceresi geniş
yol = {"delta": "s3a://tablolar/kesme_delta", "parquet": "s3a://islenmis/kesme_parquet"}[a.hedef]
import time
w = buyuk.write.mode("overwrite")
print(f"YAZMA_BASLADI {time.time():.1f}", flush=True)   # kesme_deneyi.sh kesme anını buna göre seçer
(w.format("delta").save(yol) if a.hedef == "delta" else w.parquet(yol))
print(f"✓ yazma tamamlandı: {a.hedef} sürüm {a.surum} {time.time():.1f}", flush=True)
spark.stop()
