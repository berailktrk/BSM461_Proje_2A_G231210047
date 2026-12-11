# -*- coding: utf-8 -*-
"""Kafka konu tasarımı (Z8): konuyu hesaplanan bölüm sayısıyla kur, bölümler arası dağılımı ölç.

  docker compose exec araclar python araclar/kafka_konu.py kur --bolum 6 --sil   # konuyu sil + yeniden kur
  docker compose exec araclar python araclar/kafka_konu.py dagilim                # bölüm başına mesaj, en dolu/ort

Bölüm sayısı gerekçesi README §Z8'de. Anahtar = ip (kitin üreticisi böyle gönderir): aynı IP'nin olayları
aynı bölüme düşer → IP başına sıra korunur, ama birkaç IP trafiğin çoğunu ürettiği için bölümler dengesiz olur.
"""
import argparse, sys, time
sys.path.insert(0, "/kit/araclar")
sys.path.insert(0, "/kit/is")
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from ortak import KAFKA

ap = argparse.ArgumentParser()
ap.add_argument("islem", choices=["kur", "dagilim"])
ap.add_argument("--konu", default="web-loglari")
ap.add_argument("--bolum", type=int, default=6)
ap.add_argument("--sil", action="store_true")
ap.add_argument("--saklama-saat", type=int, default=168, help="retention.ms (varsayılan 7 gün)")
a = ap.parse_args()
yonetici = AdminClient({"bootstrap.servers": KAFKA})

if a.islem == "kur":
    if a.sil and a.konu in yonetici.list_topics(timeout=10).topics:
        yonetici.delete_topics([a.konu])[a.konu].result(30)
        while a.konu in yonetici.list_topics(timeout=10).topics:     # silme eşzamansız
            time.sleep(1)
        print(f"'{a.konu}' silindi")
    yonetici.create_topics([NewTopic(a.konu, num_partitions=a.bolum, replication_factor=1,
                                     config={"retention.ms": str(a.saklama_saat * 3600 * 1000)})])[a.konu].result(30)
    print(f"'{a.konu}' kuruldu: {a.bolum} bölüm, RF=1, saklama {a.saklama_saat} saat")
else:
    from olcum import kaydet
    meta = yonetici.list_topics(a.konu, timeout=10).topics[a.konu]
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": "dagilim-olcer"})
    adet = []
    for b in sorted(meta.partitions):
        dusuk, yuksek = c.get_watermark_offsets(TopicPartition(a.konu, b), timeout=10)
        adet.append(yuksek - dusuk)
    c.close()
    toplam = sum(adet)
    oran = max(adet) / (toplam / len(adet)) if toplam else 0
    print(f"'{a.konu}' {len(adet)} bölüm, {toplam} mesaj: {adet}  en dolu/ort = {oran:.2f}")
    if toplam:
        kaydet("kafka_bolum_dagilim", a.konu, 1, oran, "en_dolu/ortalama", f"{toplam} mesaj", f"bölüm başına={adet}")
