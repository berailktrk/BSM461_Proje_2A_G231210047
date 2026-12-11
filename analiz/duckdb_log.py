# -*- coding: utf-8 -*-
"""Z1/Z5 tek makine tabanı — Spark'ın ölçtüğü sorguların aynısı DuckDB ile, aynı Parquet üzerinde.

  docker compose exec araclar python analiz/duckdb_log.py

H01-detay: "DuckDB ile Spark'ı karşılaştırın". Adil olsun diye:
  · girdi aynı: s3://islenmis/log/ (Spark'ın yazdığı tarih bölümlü snappy Parquet), S3 üzerinden okunur
  · sorgu aynı: Q1 = bicim_log.py'deki "5xx'leri yola göre say", Q2 = perf_log.py Karar B'deki gün×saat 5xx oranı
  · ölçüm aynı: 1 ısınma + 3 tekrar, sonuç tamamen üretilir (fetchall) — Spark tarafında noop yazma
  · Spark sürücü+yürütücü aynı makinede (local[*]); DuckDB de aynı Docker CPU'larını kullanır
"""
import sys, time
sys.path.insert(0, "/kit/is")
import duckdb
from olcum import kaydet

con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs;")
con.execute("SET s3_endpoint='s3:8333'; SET s3_use_ssl=false; SET s3_url_style='path';"
            "SET s3_access_key_id='bsm461'; SET s3_secret_access_key='bsm461-gizli'; SET s3_region='us-east-1';")
KAYNAK = "read_parquet('s3://islenmis/log/*/*.parquet', hive_partitioning=true)"
n = con.execute(f"SELECT count(*) FROM {KAYNAK}").fetchone()[0]
veri = f"{n} temiz satır Parquet (S3)"
print(f"{veri}; DuckDB {duckdb.__version__}, threads={con.execute('SELECT current_setting(%s)' % repr('threads')).fetchone()[0]}")

SORGULAR = {
    "q1_5xx_yol": f"SELECT yol, count(*) FROM {KAYNAK} WHERE durum >= 500 GROUP BY yol",
    "q2_gun_saat_oran": f"""
        WITH h AS (SELECT tarih, saat_tr, count(*) AS hata FROM {KAYNAK} WHERE durum >= 500 GROUP BY ALL),
             t AS (SELECT tarih, saat_tr, count(*) AS istek FROM {KAYNAK} GROUP BY ALL)
        SELECT * FROM h JOIN t USING (tarih, saat_tr)""",
}
for ad, sql in SORGULAR.items():
    sureler = []
    for i in range(4):                       # 0. tur ısınma, kayda girmez
        t0 = time.perf_counter()
        satir = len(con.execute(sql).fetchall())
        if i:
            sureler.append(time.perf_counter() - t0)
    for i, x in enumerate(sureler, 1):
        kaydet("duckdb_sorgu_sure", ad, i, x, "s", veri, f"{satir} sonuç satırı; 1 ısınma hariç")
    print(f"{ad:18s} " + "  ".join(f"{x:.2f}" for x in sureler) + f"  → ortanca {sorted(sureler)[1]:.2f} s ({satir} satır)")
