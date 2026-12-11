#!/usr/bin/env bash
# Z7 atomik yazma deneyi: aynı büyük overwrite'ı Delta'ya ve çıplak Parquet klasörüne yap, ikincisini yarıda kes.
#   docker compose exec spark bash testler/kesme_deneyi.sh
# Kesme = SIGKILL: süreç anında ölür (OOM-killer, elektrik kesintisi, kapsayıcının öldürülmesi gibi). İkinci denemede
# SIGINT kullanıldı ama etkileşimsiz bash '&' ile başlatılan işlerde SIGINT'i yok sayar → yazma bitti, deney geçersiz
# (kanit/kirilma-deneyi-atomik-yazma-gecersiz-sigint-yoksayildi.txt). SIGKILL'de kapanış kancası da çalışmaz → en kötü durum.
# Kesme anı = hedef klasör ilk kez değiştikten 1 s sonra (dosyalar yazılıyor, iş bitmedi). Önceki geçersiz denemeler:
#   · sabit süre (toplamın yarısı): JVM açılışı + okuma ~20 s → kesme yazmadan önce (…-gecersiz-erken-kesme.txt)
#   · yazma başladıktan W/2 sonra: Spark sürenin çoğunu shuffle'da geçirir, dosyalar son ~2 s'de yazılır →
#     kesme yine dosyalardan önce, klasörde iz yok (…-gecersiz-shuffle-sirasinda.txt)
set -u
cd /kit
GUNLUK=kanit/kirilma-deneyi-atomik-yazma.txt
: > "$GUNLUK"
log() { echo "$@" | tee -a "$GUNLUK"; }
# İlk denemede (1g sürücü, local[*]=24 görev) yazma OOM ile düştü: her Parquet yazıcısı bellekte bir satır grubu
# tamponu tutar, 24 eşzamanlı yazıcı 1 GB'a sığmaz (kanit/kirilma-deneyi-oom-1g-24yazici.txt). Deney için:
SS="spark-submit --driver-memory 3g --master local[8]"
declare -A FILER=([delta]=/buckets/tablolar/kesme_delta [parquet]=/buckets/islenmis/kesme_parquet)
zaman() { grep -oE "$1 [0-9.]+" "$2" | awk '{print $NF}'; }

for H in delta parquet; do
  log "════ $H: 1) tam yazma (sürüm 1) ════"
  $SS is/kesme_yaz.py --hedef $H --surum 1 > /tmp/tam_$H.log 2>&1
  grep -q "✓ yazma" /tmp/tam_$H.log || { log "HATA: tam yazma tamamlanmadı, deney durdu"; tail -5 /tmp/tam_$H.log | tee -a "$GUNLUK"; exit 1; }
  log "════ $H: 2) ikinci yazma (sürüm 2) — dosyalar yazılırken öldürülüyor ════"
  $SS is/kesme_yaz.py --hedef $H --surum 2 > /tmp/kesme_$H.log 2>&1 &
  PID=$!
  until grep -q YAZMA_BASLADI /tmp/kesme_$H.log || ! kill -0 $PID 2>/dev/null; do sleep 0.5; done
  python3 testler/klasor_izle.py "${FILER[$H]}" 300 | tee -a "$GUNLUK"
  sleep 1                                   # ilk dosyalar yazıldı, iş henüz bitmedi
  kill -KILL $PID 2>/dev/null; log "SIGKILL gönderildi (hedef klasör değiştikten 1 s sonra)"
  wait $PID; log "çıkış kodu: $? (137 = SIGKILL ile öldü)"
  grep -E "✓ yazma" /tmp/kesme_$H.log | tee -a "$GUNLUK" || log "(sürüm 2 tamamlanmadı)"
done
log "════ 3) kesmeden sonra durum ════"
$SS is/kesme_kontrol.py --asama kesme_sonrasi 2>&1 | grep -E "^\[|geçmişi" | tee -a "$GUNLUK"
