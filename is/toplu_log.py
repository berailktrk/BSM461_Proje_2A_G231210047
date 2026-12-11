# -*- coding: utf-8 -*-
"""TOPLU HAT (Z5) — ham JSON (S3) → temizle → boyut join → KVKK takma ad → Parquet + Delta.

  docker compose exec spark spark-submit is/toplu_log.py

Adımlar ve gerekçeleri raporun 5. ve 7. bölümünde; burada yalnızca neyin neden yapıldığının kısa notu var.
Sorgular ayrı işte (is/sorgular_log.py): ETL bir kez çalışır, sorgular Delta tablosunu defalarca okur.
"""
import os, secrets, sys, time
sys.path.insert(0, "/kit/is")
from pyspark.sql import SparkSession, functions as F, types as T
from olcum import kaydet, explain_kaydet

HAM = "s3a://ham/log/"
BOYUT = "s3a://ham/boyut/log/ip_bilgisi.csv"
PARQUET = "s3a://islenmis/log/"
TABLO = "s3a://tablolar/log"
KARANTINA = "s3a://tablolar/log_karantina"

# Şemayı elle veriyoruz: çıkarım (inference) bütün JSON'u bir kez fazladan okur (H2) ve kirli bir
# kayıtta tipi yanlış tahmin edebilir. Elle şema = tek okuma + sabit tipler.
SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType()), T.StructField("ip", T.StringType()),
    T.StructField("yontem", T.StringType()), T.StructField("yol", T.StringType()),
    T.StructField("durum", T.IntegerType()), T.StructField("bayt", T.LongType()),
    T.StructField("sure_ms", T.DoubleType()), T.StructField("ajan", T.StringType()),
])
KRITIK = ["olay_zamani", "yol", "durum"]          # bunlar yoksa olay hiçbir soruya cevap veremez


def ip_tuzu():
    """KVKK: IP'yi tuzlu özetle takma ada çeviriyoruz. Tuz depoya girmez (.gitignore), yoksa üretilir."""
    yol = "/kit/.gizli/ip_tuz"
    if not os.path.exists(yol):
        os.makedirs(os.path.dirname(yol), exist_ok=True)
        with open(yol, "w") as f:
            f.write(secrets.token_hex(32))
    return open(yol).read().strip()


spark = SparkSession.builder.appName("toplu-log").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
t_bas = time.time()

# ── 1. Oku ────────────────────────────────────────────────────────────────
ham = (spark.read.schema(SEMA).json(HAM)
       .withColumn("zaman", F.to_timestamp("olay_zamani")))
n_ham = ham.count()

# ── 2. Kirli kayıtlar: kritik alanı eksik olan karantinaya, diğerleri kalır ───────
# Atmak yerine ayırıyoruz: denetlenebilir kalsın, üretici düzelirse geri alınabilsin.
kritik_eksik = F.lit(False)
for c in KRITIK:
    kritik_eksik = kritik_eksik | F.col(c).isNull()
kritik_eksik = kritik_eksik | F.col("zaman").isNull()           # biçimi bozuk zaman damgası da kritik
neden = F.concat_ws(",", *[F.when(F.col(c).isNull(), F.lit(c + "_yok")) for c in KRITIK + ["zaman"]])
etiketli = ham.withColumn("kritik_eksik", kritik_eksik)
karantina = etiketli.filter("kritik_eksik").withColumn("neden", neden).drop("kritik_eksik")
gecerli = etiketli.filter(~F.col("kritik_eksik")).drop("kritik_eksik")

# Kritik olmayan boşlar (ip, yontem, bayt, sure_ms, ajan) satırı geçersiz kılmaz: o soruda null olarak
# sayılmaz (Spark'ın sum/avg'si null'ı atlar). Kaç tane olduklarını ayrıca sayıyoruz.
bos_sayilari = gecerli.select([F.sum(F.col(c).isNull().cast("int")).alias(c)
                               for c in ["ip", "yontem", "bayt", "sure_ms", "ajan"]]).first().asDict()

# ── 3. Tekrarlar: olay kimliği yok → bütün alanlar aynıysa aynı olaydır ───────────
# Milisaniyelik zaman + IP + yol + bayt + süre aynı olan iki GERÇEK istek pratikte olmaz; bu varsayım raporda.
tekilsiz_n = gecerli.count()
temiz = gecerli.dropDuplicates(["olay_zamani", "ip", "yontem", "yol", "durum", "bayt", "sure_ms", "ajan"])

# ── 4. Boyut join (küçük tablo → broadcast) ve KVKK takma ad ──────────────────────
ipb = (spark.read.option("header", True).csv(BOYUT)
       .select("ip", "ulke", "kurum_turu"))
temiz = temiz.join(F.broadcast(ipb), "ip", "left")
tuz = ip_tuzu()
temiz = (temiz
         .withColumn("ip_takma", F.when(F.col("ip").isNotNull(),
                                        F.substring(F.sha2(F.concat(F.lit(tuz), F.col("ip")), 256), 1, 16)))
         .drop("ip", "olay_zamani")
         .withColumn("tarih", F.to_date("zaman"))
         .withColumn("saat_tr", F.hour(F.col("zaman") + F.expr("INTERVAL 3 HOURS")))
         .withColumn("yol_sablon", F.regexp_replace(F.regexp_replace("yol", r"^/urun/\d+$", "/urun/{id}"),
                                                    r"^/api/stok/\d+$", "/api/stok/{id}"))
         .withColumn("ajan_bot", F.col("ajan").rlike("(?i)bot|curl")))
karantina = karantina.drop("ip").withColumn("tarih", F.to_date("zaman"))   # karantinada da ham IP tutulmaz

explain_kaydet(temiz, "explain-1-etl.txt",
               "ETL planı: JSON okuma → tekrar ayıklama (Exchange) → ip_bilgisi ile broadcast join")

# ── 5. Parquet (bölüm: tarih) ─────────────────────────────────────────────
# repartition("tarih"): her gün tek görevden yazılır → gün başına tek dosya (küçük dosya problemi, Z4).
t0 = time.time()
temiz.repartition("tarih").write.mode("overwrite").partitionBy("tarih").parquet(PARQUET)
s_parquet = time.time() - t0

# ── 6. Delta tablosu + karantina tablosu ──────────────────────────────────────
t0 = time.time()
(spark.read.parquet(PARQUET).repartition("tarih")
 .write.format("delta").mode("overwrite").partitionBy("tarih").save(TABLO))
s_delta = time.time() - t0
karantina.coalesce(1).write.format("delta").mode("overwrite").save(KARANTINA)

n_temiz = spark.read.format("delta").load(TABLO).count()
n_kar = spark.read.format("delta").load(KARANTINA).count()
n_tekrar = tekilsiz_n - n_temiz

print(f"ham satır            : {n_ham:,}")
print(f"karantina (kritik)   : {n_kar:,}")
print(f"tekrar eden (atıldı) : {n_tekrar:,}")
print(f"temiz tabloda        : {n_temiz:,}")
print(f"kritik olmayan boşlar: {bos_sayilari}")
print(f"süre: Parquet {s_parquet:.1f} s · Delta {s_delta:.1f} s · toplam {time.time()-t_bas:.1f} s")
assert n_ham == n_kar + n_tekrar + n_temiz, "satır muhasebesi tutmuyor"

veri = f"{n_ham} ham olay, 14 gün"
for ad, d in [("ham_satir", n_ham), ("karantina_kritik_eksik", n_kar), ("tekrar_atilan", n_tekrar),
              ("temiz_satir", n_temiz)] + [(f"bos_{k}", v) for k, v in bos_sayilari.items()]:
    kaydet("kirli_veri", ad, 1, d, "satır", veri)
kaydet("etl_sure", "parquet_yazma", 1, s_parquet, "s", veri)
kaydet("etl_sure", "delta_yazma", 1, s_delta, "s", veri)
spark.stop()
