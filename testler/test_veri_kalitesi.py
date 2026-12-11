# -*- coding: utf-8 -*-
"""Toplu hattın veri kalitesi ve gizlilik testleri. Her test bağımsız bir assert; sonuç kanit/test-sonuclari.txt'ye.

  docker compose exec spark spark-submit testler/test_veri_kalitesi.py

T1 satır hesabı   : ham = karantina + atılan tekrar + temiz (hiçbir satır sessizce kaybolmaz)
T2 tekrar farkı   : üreticinin bildirdiği tekrar − ETL'in attığı tekrar = karantinaya düşen kirli tekrar sayısı
T3 temiz tablo    : kritik alanlarda boş yok, birebir aynı satır yok
T4 KVKK           : işlenmiş Parquet/Delta/karantinada 'ip' sütunu yok, hiçbir metin sütununda IPv4 deseni yok
T5 takma ad       : ip_takma 16 onaltılık karakter; farklı IP sayısı ile farklı takma ad sayısı aynı (çakışma yok)
T6 Parquet=Delta  : iki çıktı aynı satır sayısını taşır
"""
import re, sys, traceback
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("test-veri-kalitesi").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
SEMA = "olay_zamani STRING, ip STRING, yontem STRING, yol STRING, durum INT, bayt LONG, sure_ms DOUBLE, ajan STRING"
ALANLAR = ["olay_zamani", "ip", "yontem", "yol", "durum", "bayt", "sure_ms", "ajan"]
ham = spark.read.schema(SEMA).json("s3a://ham/log/").withColumn("zaman", F.to_timestamp("olay_zamani"))
delta = spark.read.format("delta").load("s3a://tablolar/log")
pq = spark.read.parquet("s3a://islenmis/log/")
kar = spark.read.format("delta").load("s3a://tablolar/log_karantina")
kritik_eksik = F.col("olay_zamani").isNull() | F.col("yol").isNull() | F.col("durum").isNull() | F.col("zaman").isNull()
IPV4 = r"\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b"
sonuc = []


def test(ad):
    def sar(fn):
        try:
            mesaj = fn()
            sonuc.append(f"✅ {ad}: {mesaj}")
        except Exception as e:
            sonuc.append(f"❌ {ad}: {e!r}")
            traceback.print_exc()
    return sar


@test("T1 satır hesabı")
def _():
    n_ham, n_kar, n_tem = ham.count(), kar.count(), delta.count()
    n_tekrar = ham.filter(~kritik_eksik).count() - ham.filter(~kritik_eksik).dropDuplicates(ALANLAR).count()
    assert n_ham == n_kar + n_tekrar + n_tem, (n_ham, n_kar, n_tekrar, n_tem)
    return f"{n_ham} = {n_kar} karantina + {n_tekrar} tekrar + {n_tem} temiz"


@test("T2 tekrar farkı")
def _():
    uretim = open("/kit/kanit/toplu-uretim.txt", encoding="utf-8").read()
    uretici = int(re.search(r"içinde ([\d.]+) tekrar", uretim).group(1).replace(".", ""))
    gecerli = ham.filter(~kritik_eksik)
    etl = gecerli.count() - gecerli.dropDuplicates(ALANLAR).count()
    kirli = ham.filter(kritik_eksik)
    kirli_tekrar = kirli.count() - kirli.dropDuplicates(ALANLAR).count()
    # ETL'in tekrarı tam kayıt eşitliğiyle bulması, ayrıca rastgele iki olayın birebir aynı çıkması da tekrar sayılır
    assert uretici == etl + kirli_tekrar, (uretici, etl, kirli_tekrar)
    return f"üretici {uretici} = geçerli kayıtlardaki {etl} + karantinadaki {kirli_tekrar}"


@test("T3 temiz tablo")
def _():
    bos = delta.filter(F.col("zaman").isNull() | F.col("yol").isNull() | F.col("durum").isNull()).count()
    assert bos == 0, f"{bos} kritik boş"
    n, d = delta.count(), delta.drop("tarih").distinct().count()
    assert n == d, f"{n - d} birebir aynı satır"
    return f"{n} satır, kritik boş 0, birebir tekrar 0"


@test("T4 KVKK: ham IP yok")
def _():
    for ad, df in [("parquet", pq), ("delta", delta), ("karantina", kar)]:
        assert "ip" not in df.columns, f"{ad} tablosunda 'ip' sütunu var"
        metin = [f.name for f in df.schema.fields if f.dataType.simpleString() == "string"]
        bulunan = df.filter(F.greatest(*[F.col(c).rlike(IPV4) for c in metin])).count()
        assert bulunan == 0, f"{ad}: {bulunan} satırda IPv4 deseni"
    return "3 tabloda 'ip' sütunu yok, metin sütunlarında IPv4 deseni 0"


@test("T5 takma ad")
def _():
    kotu = delta.filter(~F.col("ip_takma").rlike("^[0-9a-f]{16}$")).count()
    assert kotu == 0, f"{kotu} biçimsiz takma ad"
    n_ip = ham.filter(~kritik_eksik & F.col("ip").isNotNull()).select("ip").distinct().count()
    n_takma = delta.filter(F.col("ip_takma").isNotNull()).select("ip_takma").distinct().count()
    assert n_ip == n_takma, (n_ip, n_takma)
    return f"{n_ip} farklı IP ↔ {n_takma} farklı takma ad (çakışma yok)"


@test("T6 Parquet = Delta")
def _():
    a, b = pq.count(), delta.count()
    assert a == b, (a, b)
    return f"{a} = {b}"


rapor = "\n".join(sonuc)
print("\n" + rapor)
with open("/kit/kanit/test-sonuclari.txt", "w", encoding="utf-8") as f:
    f.write("testler/test_veri_kalitesi.py\n" + rapor + "\n")
spark.stop()
sys.exit(0 if all(s.startswith("✅") for s in sonuc) else 1)
