# -*- coding: utf-8 -*-
"""Kesme deneyinden sonra hedeflerin durumu: okunabiliyor mu, kaç satır, hangi sürüm, kaç dosya?

  spark-submit is/kesme_kontrol.py --asama <ad>
"""
import argparse, sys
sys.path.insert(0, "/kit/is")
from pyspark.sql import SparkSession, functions as F
from olcum import kaydet

ap = argparse.ArgumentParser()
ap.add_argument("--asama", required=True)
a = ap.parse_args()
spark = SparkSession.builder.appName("kesme-kontrol").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
jvm, hconf = spark._jvm, spark._jsc.hadoopConfiguration()


def dosya_sayisi(yol):
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(hconf)
    if not fs.exists(p):
        return 0
    it, n = fs.listFiles(p, True), 0
    while it.hasNext():
        if it.next().getPath().getName().endswith(".parquet"):
            n += 1
    return n


for hedef, yol, okuyucu in [("delta", "s3a://tablolar/kesme_delta", lambda y: spark.read.format("delta").load(y)),
                            ("parquet", "s3a://islenmis/kesme_parquet", lambda y: spark.read.parquet(y))]:
    try:
        df = okuyucu(yol)
        n = df.count()
        surumler = sorted(r[0] for r in df.select("yazma_surumu").distinct().collect())
        sonuc = f"okunabildi · {n:,} satır · içindeki yazma sürümleri {surumler}"
    except Exception as h:                                    # yarım kalan çıplak Parquet burada patlayabilir
        n, sonuc = -1, f"OKUNAMADI: {type(h).__name__}: {str(h).splitlines()[0][:160]}"
    d = dosya_sayisi(yol)
    print(f"[{a.asama}] {hedef:8s} {sonuc} · diskte {d} .parquet dosyası")
    kaydet("kesme_deneyi", f"{a.asama}_{hedef}_satir", 1, n, "satır", "temiz tablo × 6", sonuc)
    kaydet("kesme_deneyi", f"{a.asama}_{hedef}_dosya", 1, d, "dosya", "temiz tablo × 6")
    if hedef == "delta":
        try:
            for r in spark.sql(f"DESCRIBE HISTORY delta.`{yol}`").select("version", "operation").collect():
                print(f"           delta geçmişi: v{r['version']} {r['operation']}")
        except Exception:
            pass
spark.stop()
