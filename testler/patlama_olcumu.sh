#!/usr/bin/env bash
# Canlı uyarı gecikmesi ölçümü (Z8): üreticinin günlük büyük 5xx patlaması akış işine canlı girer, uyarının ne zaman
# basıldığı ölçülür. Patlama saati veriden bulundu (analiz/esik_analizi.py, t2_gun_en_kotu_saat.csv); canlı saat
# üreticinin aynı gün tohumundan gelir: 2026-12-08 için TR 15:00–15:10 (UTC 12:00–12:10).
#   bash testler/patlama_olcumu.sh ["2026-12-08 11:50" (UTC)] [sure_s=1500] [hiz=6000]
# Ana makineden; kitin 1. proje yığınını kullanır (../docker_kilit.sh ile).
set -u
BAS=${1:-"2026-12-08 11:50"}; SURE=${2:-1500}; HIZ=${3:-6000}; E=ana
G=kanit/patlama-olcumu.txt
log() { echo "[$(date -u +%H:%M:%S)] $*" | tee -a "$G"; }

hedef=$(date -u -d "$BAS" +%s); onceden=$(( hedef - 600 ))
while [ "$(date -u +%s)" -lt "$onceden" ]; do sleep 30; done      # yığını 10 dk önce kaldır
bash ../docker_kilit.sh al log 50
docker compose --profile arama --profile pano up -d > /dev/null 2>&1
until docker compose exec -T araclar python -c "import urllib.request;urllib.request.urlopen('http://kibana:5601/api/status')" 2>/dev/null; do sleep 5; done
log "yığın hazır; akış işi sıfırlanıyor ($E)"
bash testler/akis_sifirla.sh $E > /dev/null 2>&1
docker compose exec -T araclar python araclar/kibana_kur.py | tail -1 | tee -a "$G"
while [ "$(date -u +%s)" -lt "$hedef" ]; do sleep 5; done
log "akış + üretici: hiz $HIZ × $SURE s"
bash testler/akis_calistir.sh $E $HIZ $SURE | tee -a "$G"
bash testler/akis_bitir.sh $E patlama | sed "s/^/    /" | tee -a "$G"
log "uyarılar (ilk ve son):"
grep "UYARI" kanit/akis-konsol-$E.log | sed -n '1p;$p' | tee -a "$G"
log "uyarı sayısı: $(grep -c UYARI kanit/akis-konsol-$E.log)"
docker compose exec -T araclar python analiz/es_sorgular.py | tee -a "$G"
docker compose exec -T araclar python analiz/akis_ozet.py kanit/akis-ilerleme-$E.jsonl patlama | tee -a "$G"
log "bitti — Kibana görüntüsü için yığın ayakta bırakıldı; kilit log'de"
