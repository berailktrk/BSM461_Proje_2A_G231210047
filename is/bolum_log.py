# -*- coding: utf-8 -*-
"""Z3 — bölüm anahtarı adayları, sıcak nokta ölçümü ve tuzlama (önce/sonra).

  docker compose exec spark spark-submit is/bolum_log.py

Her aday anahtar için:
  · en büyük anahtarın toplamdaki payı
  · 8 bölüme hash ile dağıtınca en dolu ÷ ortalama  (H3 karar rehberi: > 1,5 ise sıcak nokta var)
Sonra en çarpık aday (ip) için tuzlama: anahtar = ip + rastgele(0..K-1). Önce/sonra hem dağılım hem
groupBy süresi (1 ısınma + 3 tekrar) ölçülür. Tuzlamanın bedeli: ikinci bir toplama aşaması (iki Exchange).
"""
import os, sys, time
sys.path.insert(0, "/kit/is")
from pyspark.sql import SparkSession, functions as F
from olcum import kaydet, sure_olc, explain_kaydet

BOLUM = 8
spark = SparkSession.builder.appName("bolum-log").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
log = spark.read.format("delta").load("s3a://tablolar/log").cache()
n = log.count()
veri = f"{n} temiz satır"


def denge(df, anahtar_ifadesi, ad):
    kova = df.groupBy(F.pmod(F.hash(anahtar_ifadesi), F.lit(BOLUM)).alias("b")).count().collect()
    sayilar = sorted([r["count"] for r in kova], reverse=True) + [0] * (BOLUM - len(kova))
    oran = sayilar[0] / (n / BOLUM)
    kaydet("bolum_denge", ad, 1, oran, "en_dolu/ortalama", veri, f"{BOLUM} bölüm; kovalar={sayilar}")
    return oran, sayilar


print(f"{'aday':22s} {'farklı':>8s} {'en büyük pay':>13s} {'en dolu/ort':>12s}")
for aday in ["ip_takma", "yol_sablon", "yol", "tarih", "saat_tr"]:
    farkli = log.select(aday).distinct().count()
    en_buyuk = log.groupBy(aday).count().orderBy(F.desc("count")).first()["count"]
    pay = en_buyuk / n
    oran, kovalar = denge(log, F.col(aday), aday)
    kaydet("bolum_aday_en_buyuk_pay", aday, 1, pay, "oran", veri, f"farklı değer={farkli}")
    print(f"{aday:22s} {farkli:8d} {pay:12.1%} {oran:12.2f}   {kovalar}")

# İlk 10 IP'nin payı (rapordaki "birkaç IP trafiğin çoğu" iddiasının sayısı)
ilk10 = sum(r["count"] for r in log.groupBy("ip_takma").count().orderBy(F.desc("count")).limit(10).collect())
kaydet("bolum_ilk10_ip_payi", "ip_takma", 1, ilk10 / n, "oran", veri)
print(f"\nilk 10 IP toplamın %{100*ilk10/n:.1f}'i")

# ── tuzlama: ip anahtarını K parçaya yay ─────────────────────────────────────────
K = 8
tuzlu = log.withColumn("tuz", (F.rand(seed=461) * K).cast("int"))
oran_once, _ = denge(log, F.col("ip_takma"), "ip_takma_tuzsuz")
oran_sonra, kov = denge(tuzlu, F.concat_ws("#", "ip_takma", "tuz"), f"ip_takma_tuzlu_K{K}")
print(f"tuzlama: en dolu/ort {oran_once:.2f} → {oran_sonra:.2f}   {kov}")

tuzsuz_q = log.groupBy("ip_takma").agg(F.count("*").alias("istek"), F.avg("sure_ms").alias("ort"))
tuzlu_q = (tuzlu.groupBy("ip_takma", "tuz").agg(F.count("*").alias("i"), F.sum("sure_ms").alias("s"),
                                                 F.count("sure_ms").alias("c"))
           .groupBy("ip_takma").agg(F.sum("i").alias("istek"), (F.sum("s") / F.sum("c")).alias("ort")))
explain_kaydet(tuzlu_q, "explain-4-tuzlama.txt", "Tuzlanmış iki aşamalı toplama (ip_takma + tuz → ip_takma)")

# AQE kapalı: AQE çarpık bölümleri kendisi bölebilir/birleştirebilir; ölçtüğümüz şey tuzlamanın kendisi olsun.
spark.conf.set("spark.sql.adaptive.enabled", "false")
spark.conf.set("spark.sql.shuffle.partitions", str(BOLUM))
for ad, q in [("tuzsuz", tuzsuz_q), ("tuzlu_K8", tuzlu_q)]:
    s = sure_olc(lambda: q.write.format("noop").mode("overwrite").save(), tekrar=3)
    for i, x in enumerate(s, 1):
        kaydet("tuzlama_sure", ad, i, x, "s", veri, "groupBy ip; AQE kapalı; 8 shuffle bölümü; 1 ısınma hariç")
    print(f"groupBy {ad:9s} " + "  ".join(f"{x:.2f}" for x in s))
# Spark UI ekran görüntüsü için arayüzü açık tut: docker compose exec -e BEKLE=180 spark spark-submit ...
time.sleep(int(os.environ.get("BEKLE", "0")))
spark.stop()
