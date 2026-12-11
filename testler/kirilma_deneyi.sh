#!/usr/bin/env bash
# Akış hattında yeniden başlatma ve kırılma deneyleri (ana makineden, kit ayakta, ES açık):
#   bash testler/kirilma_deneyi.sh [yeniden|kafka|s3|tepe]...     (argümansız: hepsi sırayla)
#
#   yeniden : üretici akarken akış işi SIGKILL ile öldürülür (çökme), 20 s sonra aynı checkpoint ile başlatılır
#   kafka   : üretici ve akış işi çalışırken Kafka 30 s durdurulur
#   s3      : akış işi çalışırken S3 (SeaweedFS) 30 s durdurulur → checkpoint/Delta yazılamaz
#   tepe    : kartın tepe yükü (2 × 6.000 = 12.000/s) 120 s
# Her deneyde sonra: akış işi Kafka'yı boşaltır, is/akis_kontrol.py kayıp/çift yazımı ölçer, ES belge sayısı
# tekil olay sayısıyla karşılaştırılır. Günlük: kanit/kirilma-deneyi-akis.txt
set -u
GUNLUK=kanit/kirilma-deneyi-akis.txt
log() { echo "[$(date -u +%H:%M:%S)] $*" | tee -a "$GUNLUK"; }
akis_baslat() {
  MSYS_NO_PATHCONV=1 docker compose exec -d spark bash -c "spark-submit --driver-memory 3g is/akis_log.py --etiket $1 >> /kit/kanit/akis-konsol-$1.log 2>&1"
}
akis_hazir() { local n=$(wc -l 2>/dev/null < kanit/akis-ilerleme-$1.jsonl || echo 0); until [ "$(wc -l 2>/dev/null < kanit/akis-ilerleme-$1.jsonl || echo 0)" -gt "$n" ]; do sleep 2; done; }
uretici() {   # arka planda; çıktısı kanit/akis-uretim-<etiket>.txt
  docker compose exec -T araclar python araclar/uretici.py --sablon log --grup G231210047 --hiz $2 --sure $3 2>&1 \
    | grep -E "✓|→|rror|ail" > kanit/akis-uretim-$1.txt &
  UPID=$!
}
es_say() {
  docker compose exec -T araclar python -c "
import json,urllib.request
print(json.load(urllib.request.urlopen('http://elasticsearch:9200/log-olaylar/_count'))['count'])" 2>/dev/null || echo "?"
}
bitir() {
  wait $UPID 2>/dev/null; log "üretici: $(tr '\n' ' ' < kanit/akis-uretim-$1.txt)"
  # akış işi ölmüşse (ör. S3 kesintisinde) yeniden başlat: kurtarma da deneyin parçası
  if [ -z "$(docker compose exec -T spark pgrep -f "akis_log.py --etiket $1")" ]; then
    log "akış işi ayakta değil → aynı checkpoint ile yeniden başlatılıyor"; akis_baslat $1
  fi
  bash testler/akis_bitir.sh $1 $2 | sed "s/^/    /" | tee -a "$GUNLUK"
  log "ES log-olaylar belge sayısı: $(es_say)  (tekil olay sayısına eşit olmalı: _id = olay_id)"
  docker compose exec -T spark pkill -KILL -f akis_log.py || true
}
hazirla() { bash testler/akis_sifirla.sh $1 > /dev/null 2>&1; akis_baslat $1; akis_hazir $1; }

for D in ${@:-yeniden kafka s3 tepe}; do
  case $D in
  yeniden)
    log "════ yeniden başlatma: 2000/s × 240 s, 100. saniyede akış işi SIGKILL ════"
    hazirla yb; uretici yb 2000 240
    sleep 100; docker compose exec -T spark pkill -KILL -f "akis_log.py" ; log "akış işi öldürüldü (SIGKILL)"
    sleep 20; akis_baslat yb; log "akış işi aynı checkpoint ile yeniden başlatıldı"
    bitir yb yeniden_baslatma_sonrasi ;;
  kafka)
    log "════ Kafka kesintisi: 2000/s × 180 s, 60. saniyede Kafka 30 s durur ════"
    hazirla kk; uretici kk 2000 180
    sleep 60; docker compose stop kafka > /dev/null 2>&1; log "Kafka durduruldu"
    sleep 30; docker compose start kafka > /dev/null 2>&1; log "Kafka başlatıldı"
    until MSYS_NO_PATHCONV=1 docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list > /dev/null 2>&1; do sleep 2; done
    log "Kafka yeniden hizmette"
    bitir kk kafka_kesintisi_sonrasi ;;
  s3)
    log "════ S3 kesintisi: 2000/s × 180 s, 60. saniyede S3 30 s durur ════"
    hazirla s3k; uretici s3k 2000 180
    sleep 60; docker compose stop s3 > /dev/null 2>&1; log "S3 durduruldu"
    sleep 30; docker compose start s3 > /dev/null 2>&1; log "S3 başlatıldı"
    until [ "$(docker inspect -f '{{.State.Health.Status}}' $(docker compose ps -q s3))" = healthy ]; do sleep 2; done
    log "S3 sağlıklı"; sleep 10
    log "akış işi durumu: $(docker compose exec -T spark pgrep -f 'akis_log.py --etiket s3k' > /dev/null && echo ayakta || echo öldü)"
    grep -m3 -E "Exception|StreamingQueryException" kanit/akis-konsol-s3k.log | cut -c1-220 | sed "s/^/    /" | tee -a "$GUNLUK"
    bitir s3k s3_kesintisi_sonrasi ;;
  tepe)
    log "════ tepe yük: 12000/s × 120 s ════"
    hazirla tepe; bas=$(date +%s); uretici tepe 12000 120; wait $UPID
    log "üretici duvar süresi $(( $(date +%s) - bas )) s"
    bitir tepe tepe_yuk_sonrasi
    docker compose exec -T araclar python analiz/akis_ozet.py kanit/akis-ilerleme-tepe.jsonl tepe | sed "s/^/    /" | tee -a "$GUNLUK" ;;
  esac
done
