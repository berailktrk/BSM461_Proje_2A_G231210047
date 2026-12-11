#!/usr/bin/env bash
# Bir akış deneyi (ana makineden):  bash testler/akis_calistir.sh <etiket> <hiz> <sure_s> [üretici ek argümanları]
# Akış işini arka planda başlatır, ilk tetiklemeyi bekler, üreticiyi çalıştırır, Kafka bölüm dağılımını ölçer.
set -eu
E=$1; H=$2; S=$3; shift 3
MSYS_NO_PATHCONV=1 docker compose exec -d spark bash -c "spark-submit --driver-memory 3g is/akis_log.py --etiket $E > /kit/kanit/akis-konsol-$E.log 2>&1"
until [ -s kanit/akis-ilerleme-$E.jsonl ]; do sleep 2; done
echo "akış işi hazır; üretici: --hiz $H --sure $S $*"
bas=$(date +%s)
docker compose exec -T araclar python araclar/uretici.py --sablon log --grup G231210047 --hiz $H --sure $S "$@" 2>&1 \
  | grep -E "✓|→" | tee kanit/akis-uretim-$E.txt
echo "duvar_suresi_s=$(( $(date +%s) - bas ))" | tee -a kanit/akis-uretim-$E.txt
docker compose exec -T araclar python araclar/kafka_konu.py dagilim | tee -a kanit/akis-uretim-$E.txt
