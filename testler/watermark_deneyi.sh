#!/usr/bin/env bash
# 🔴 Watermark deneyi (ana makineden): aynı süre ve hızla üç koşu, her biri temiz konu/çıktıyla.
#   bash testler/watermark_deneyi.sh [etiket...]   (argümansız: üçü de)
#   wm_kart  : kartın geç oranı (0,01, en fazla 2 dk)
#   wm_gec30 : --gec-orani 0.3 (yönergenin istediği), en fazla 2 dk (kart)
#   wm_gec30_6dk : --gec-orani 0.3 --gec-en-fazla-dk 6 → gecikme watermark'ı (3 dk) aşar
set -eu
HIZ=2000; SURE=240
for k in "wm_kart|" "wm_gec30|--gec-orani 0.3" "wm_gec30_6dk|--gec-orani 0.3 --gec-en-fazla-dk 6"; do
  E=${k%%|*}; ARG=${k#*|}
  [ $# -gt 0 ] && [[ " $* " != *" $E "* ]] && continue
  echo "════ $E ($ARG) ════"
  bash testler/akis_sifirla.sh $E > /dev/null 2>&1
  rm -f kanit/akis-kontrol-$E.txt
  bash testler/akis_calistir.sh $E $HIZ $SURE $ARG
  bash testler/akis_bitir.sh $E son
  docker compose exec -T spark pkill -KILL -f akis_log.py || true
done
