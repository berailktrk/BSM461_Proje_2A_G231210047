#!/usr/bin/env bash
# Akış işinin Kafka'daki her şeyi işlemesini bekler, teslim/watermark kontrolünü çalıştırır, işi durdurur.
#   bash testler/akis_bitir.sh <etiket> [asama]
set -eu
E=$1; A=${2:-son}
# Boşaldı = (üretici bittikten sonra) bronz ve es_olay sorgularının son kaydında girdi 0.
# Spark boş tetiklemeler için ilerleme olayını yalnızca bir kez yayar; "son iki kayıt 0" koşulu bu yüzden
# hiç sağlanmadı ve ilk koşu 9 saat bekledi.
until python - "$E" <<'PY'
import json, sys
k = [json.loads(s) for s in open(f"kanit/akis-ilerleme-{sys.argv[1]}.jsonl", encoding="utf-8")]
son = lambda q: [x["girdi"] for x in k if x["sorgu"] == q][-1:]
sys.exit(0 if all(len(son(q)) == 1 and sum(son(q)) == 0 for q in ["bronz", "es_olay"]) else 1)
PY
do sleep 5; done
echo "akış işi Kafka'yı boşalttı"
docker compose exec -T spark spark-submit is/akis_kontrol.py --etiket $E --asama $A 2>&1 | grep -E "^K[12]|^   →" | tee -a kanit/akis-kontrol-$E.txt
