# -*- coding: utf-8 -*-
"""Z7 — Delta Lake: ikinci yazma (düzeltme), sürüm geçmişi, zaman yolculuğu.

  docker compose exec spark spark-submit is/delta_log.py

Düzeltme: kritik olmayan 'yontem' alanı boş gelen kayıtlar 'BILINMIYOR' olarak işaretlenir (UPDATE).
UPDATE yalnızca etkilenen dosyaları yeniden yazar ve tek bir commit'tir: okuyan biri ya eski ya yeni sürümü görür.
Yarıda kesme deneyi ayrı: testler/kesme_deneyi.sh
"""
import sys
sys.path.insert(0, "/kit/is")
from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F
from olcum import kaydet

TABLO = "s3a://tablolar/log"
spark = SparkSession.builder.appName("delta-log").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
dt = DeltaTable.forPath(spark, TABLO)

once = dt.history(1).select("version").first()["version"]
bos_once = spark.read.format("delta").load(TABLO).filter(F.col("yontem").isNull()).count()

dt.update(condition=F.col("yontem").isNull(), set={"yontem": F.lit("BILINMIYOR")})

sonra = dt.history(1).select("version").first()["version"]
bos_sonra = spark.read.format("delta").load(TABLO).filter(F.col("yontem").isNull()).count()
eski = spark.read.format("delta").option("versionAsOf", once).load(TABLO)
bos_eski = eski.filter(F.col("yontem").isNull()).count()

print("DESCRIBE HISTORY:")
gecmis = spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`").select("version", "timestamp", "operation", "operationMetrics")
gecmis.show(truncate=60)
with open("/kit/kanit/delta-gecmis.txt", "w", encoding="utf-8") as f:
    for r in gecmis.collect():
        f.write(f"v{r['version']}  {r['timestamp']}  {r['operation']}  {dict(r['operationMetrics'] or {})}\n")

print(f"yontem boş kayıt: sürüm {once} → {bos_once}, sürüm {sonra} → {bos_sonra}; "
      f"versionAsOf={once} ile okunan eski sürüm → {bos_eski}")
assert bos_sonra == 0 and bos_eski == bos_once, "zaman yolculuğu eski sürümü vermedi"
veri = f"Delta tablosu sürüm {once}→{sonra}"
kaydet("delta_zaman_yolculugu", "yontem_bos_eski_surum", 1, bos_eski, "satır", veri)
kaydet("delta_zaman_yolculugu", "yontem_bos_yeni_surum", 1, bos_sonra, "satır", veri)
spark.stop()
