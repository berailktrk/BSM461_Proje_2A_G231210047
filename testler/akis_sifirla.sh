#!/usr/bin/env bash
# Akış deneyleri arasında temiz başlangıç (ana makineden):  bash testler/akis_sifirla.sh <etiket>
# Akış işini durdurur, konuyu 6 bölümle yeniden kurar, ES indekslerini ve o etiketin Delta çıktısı + checkpoint'ini siler.
set -eu
E=${1:-ana}
docker compose exec -T spark pkill -INT -f "akis_log.py" || true
sleep 8; docker compose exec -T spark pkill -KILL -f "akis_log.py" || true
docker compose exec -T araclar python araclar/kafka_konu.py kur --bolum 6 --sil
docker compose exec -T araclar python araclar/es_kur_log.py --sil
docker compose exec -T araclar python - "$E" <<'PY'
import sys; sys.path.insert(0, "/kit/araclar")
from ortak import s3
c, e = s3(), sys.argv[1]
for kova, onek in [("tablolar", f"akis_{e}/"), ("islenmis", f"_checkpoint/akis_{e}/")]:
    for s in c.get_paginator("list_objects_v2").paginate(Bucket=kova, Prefix=onek):
        if s.get("Contents"):
            c.delete_objects(Bucket=kova, Delete={"Objects": [{"Key": o["Key"]} for o in s["Contents"]]})
    print(f"silindi: s3://{kova}/{onek}")
PY
rm -f kanit/akis-ilerleme-$E.jsonl kanit/akis-konsol-$E.log
