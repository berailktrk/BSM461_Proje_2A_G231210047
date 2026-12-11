# -*- coding: utf-8 -*-
"""Z5 🔴 performans kararı — iki karar, ikisi de ölçümlü (1 ısınma + 3 tekrar, ortanca).

  docker compose exec spark spark-submit is/perf_log.py

Karar A — join stratejisi: olay tablosu (milyonlarca satır) ⋈ ip_bilgisi (2.000 satır).
  broadcast: küçük tablo her yürütücüye kopyalanır → büyük tablo için Exchange YOK
  sort-merge: iki taraf da anahtara göre shuffle + sıralama (autoBroadcastJoinThreshold=-1 ile zorlanır)
Karar B — shuffle bölüm sayısı: 200 (Spark varsayılanı) ↔ 8 (kit) ↔ 24 (Docker'daki çekirdek sayısı).
  AQE kapalı ölçülür; AQE açıkken (Spark 3.5 varsayılanı) küçük bölümleri kendisi birleştirir — bu da ayrıca ölçülür.
"""
import os, sys, time
sys.path.insert(0, "/kit/is")
from pyspark.sql import SparkSession, functions as F
from olcum import kaydet, sure_olc, explain_kaydet

spark = SparkSession.builder.appName("perf-log").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
log = spark.read.format("delta").load("s3a://tablolar/log")
n = log.count()
veri = f"{n} temiz satır (Delta, snappy)"
tuz = open("/kit/.gizli/ip_tuz").read().strip()
# Boyut tablosu da aynı tuzla takma ada çevrilir → işlenmiş katmanda hiç ham IP olmadan join yapılabilir.
ipb = (spark.read.option("header", True).csv("s3a://ham/boyut/log/ip_bilgisi.csv")
       .withColumn("ip_takma", F.substring(F.sha2(F.concat(F.lit(tuz), F.col("ip")), 256), 1, 16))
       .select("ip_takma", F.col("ulke").alias("u"), F.col("kurum_turu").alias("k")).cache())
ipb.count()


def calistir(df):
    return lambda: df.write.format("noop").mode("overwrite").save()


def olc(karar, secenek, df, not_=""):
    s = sure_olc(calistir(df), tekrar=3)
    for i, x in enumerate(s, 1):
        kaydet(f"perf_{karar}", secenek, i, x, "s", veri, not_ + "; 1 ısınma hariç")
    print(f"{karar:6s} {secenek:22s} " + "  ".join(f"{x:.2f}" for x in s) + f"   ortanca {sorted(s)[1]:.2f} s")


sorgu_join = lambda: (log.join(ipb, "ip_takma", "left").groupBy("k", "saat_tr")
                      .agg(F.count("*").alias("istek"), F.avg("sure_ms").alias("ort")))

# ── Karar A ────────────────────────────────────────────────────────────────
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))   # varsayılan 10 MB
olc("join", "broadcast", sorgu_join(), "AQE açık")
explain_kaydet(sorgu_join(), "explain-5a-broadcast-join.txt", "Karar A: broadcast hash join")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
olc("join", "sort_merge", sorgu_join(), "AQE açık; autoBroadcastJoinThreshold=-1")
explain_kaydet(sorgu_join(), "explain-5b-sortmerge-join.txt", "Karar A: sort-merge join (broadcast kapalı)")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))

# ── Karar B ────────────────────────────────────────────────────────────────
sorgu_b = lambda: (log.filter(F.col("durum") >= 500).groupBy("tarih", "saat_tr").count()
                   .join(log.groupBy("tarih", "saat_tr").count().withColumnRenamed("count", "istek"),
                         ["tarih", "saat_tr"]))
spark.conf.set("spark.sql.adaptive.enabled", "false")
for b in [200, 8, 24]:
    spark.conf.set("spark.sql.shuffle.partitions", str(b))
    olc("shuffle", f"{b}_bolum_aqe_kapali", sorgu_b(), "T2 gün×saat hata oranı")
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.shuffle.partitions", "200")
olc("shuffle", "200_bolum_aqe_acik", sorgu_b(), "AQE küçük bölümleri birleştirir")
# Spark UI ekran görüntüsü için arayüzü açık tut: docker compose exec -e BEKLE=180 spark spark-submit ...
time.sleep(int(os.environ.get("BEKLE", "0")))
spark.stop()
