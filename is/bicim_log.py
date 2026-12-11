# -*- coding: utf-8 -*-
"""Z2 (dosya biçimi) + Z4 (dosya düzeni) ölçümleri.

  docker compose exec spark spark-submit is/bicim_log.py

Ölçülenler (hepsi kanit/olcumler.csv'ye):
  · ham JSON ve Parquet'in toplam boyutu, dosya sayısı, ortalama dosya boyutu
  · aynı sorgunun JSON ve Parquet üzerindeki süresi (1 ısınma + 3 tekrar)
  · snappy / zstd / gzip kodekleriyle Parquet boyutu ve aynı sorgunun okuma süresi
Sorgu: "5xx veren istekleri yola göre say" — iki sütun okur (durum, yol); sütunlu biçimin avantajı burada görünür.
Not: JSON'daki 'yol' ham yol, Parquet'teki de ham 'yol' sütunu; iki taraf aynı işi yapar.
"""
import sys
sys.path.insert(0, "/kit/is")
from pyspark.sql import SparkSession, functions as F
from olcum import kaydet, sure_olc

spark = SparkSession.builder.appName("bicim-log").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
jvm, hconf = spark._jvm, spark._jsc.hadoopConfiguration()


def boyut(yol):
    """S3 önekindeki toplam bayt ve dosya sayısı (yalnızca veri dosyaları: _delta_log, _SUCCESS hariç)."""
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(hconf)
    it = fs.listFiles(p, True)
    toplam, adet = 0, 0
    while it.hasNext():
        f = it.next()
        ad = f.getPath().getName()
        if ad.startswith(("_", ".")) or "_delta_log" in f.getPath().toString():
            continue
        toplam += f.getLen(); adet += 1
    return toplam, adet


SEMA = "olay_zamani STRING, ip STRING, yontem STRING, yol STRING, durum INT, bayt LONG, sure_ms DOUBLE, ajan STRING"
json_df = spark.read.schema(SEMA).json("s3a://ham/log/")
pq_df = spark.read.parquet("s3a://islenmis/log/")
n = pq_df.count()
veri = f"{json_df.count()} ham satır JSON / {n} temiz satır Parquet"


def sorgu(df):
    return lambda: df.filter(F.col("durum") >= 500).groupBy("yol").count().write.format("noop").mode("overwrite").save()


# ── boyut ve dosya düzeni ──────────────────────────────────────────────────
for ad, yol in [("json_ham", "s3a://ham/log/"), ("parquet_snappy_tarih_bolumlu", "s3a://islenmis/log/")]:
    b, adet = boyut(yol)
    kaydet("bicim_boyut", ad, 1, b / 1e6, "MB", veri)
    kaydet("dosya_duzeni", f"{ad}_dosya_sayisi", 1, adet, "dosya", veri)
    kaydet("dosya_duzeni", f"{ad}_ort_dosya", 1, b / max(adet, 1) / 1e6, "MB", veri)
    print(f"{ad:32s} {b/1e6:8.1f} MB  {adet:4d} dosya  ort {b/max(adet,1)/1e6:.1f} MB")

# ── aynı sorgu iki biçimde ───────────────────────────────────────────────────
for ad, df in [("json", json_df), ("parquet_snappy", pq_df)]:
    s = sure_olc(sorgu(df), tekrar=3)
    for i, x in enumerate(s, 1):
        kaydet("bicim_sorgu_sure", ad, i, x, "s", veri, "5xx'leri yola göre say; 1 ısınma hariç")
    print(f"sorgu {ad:16s} " + "  ".join(f"{x:.2f}" for x in s) + f"  → ortanca {sorted(s)[1]:.2f} s")

# ── üç kodek ──────────────────────────────────────────────────────────────────
for kodek in ["snappy", "zstd", "gzip"]:
    hedef = f"s3a://islenmis/log_kodek/{kodek}/"
    yaz = lambda: (pq_df.repartition("tarih").write.mode("overwrite").option("compression", kodek)
                   .partitionBy("tarih").parquet(hedef))
    for i, x in enumerate(sure_olc(yaz, tekrar=3), 1):
        kaydet("kodek_yazma_sure", kodek, i, x, "s", veri, "1 ısınma hariç")
    b, adet = boyut(hedef)
    s = sure_olc(sorgu(spark.read.parquet(hedef)), tekrar=3)
    kaydet("kodek_boyut", kodek, 1, b / 1e6, "MB", veri)
    for i, x in enumerate(s, 1):
        kaydet("kodek_okuma_sure", kodek, i, x, "s", veri, "aynı sorgu; 1 ısınma hariç")
    print(f"kodek {kodek:7s} {b/1e6:8.1f} MB   okuma " + "  ".join(f"{x:.2f}" for x in s))
spark.stop()
