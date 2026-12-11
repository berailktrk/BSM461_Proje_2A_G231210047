# Veri sözlüğü — Şablon 1 (web log)

Kaynak: kitin üreticisi (`araclar/uretici.py --sablon log --grup G231210047`), değiştirilmeden kullanıldı.

## Ham olay (Kafka `web-loglari` ve `s3://ham/log/tarih=*/parca-*.jsonl`)

Kafka mesaj anahtarı = `ip`. Değer = aşağıdaki JSON (UTF-8). Örnek: `kanit/ornek-olaylar.txt`.

| Alan | Tür | Örnek | Anlam | Kusurlar (üretici kasıtlı ekler) |
|---|---|---|---|---|
| olay_zamani | ISO-8601 UTC metin | `2026-12-06T01:08:19.279Z` | isteğin olay zamanı | boş olabilir; akışta %1'i ≤ 2 dk geç (kart) |
| ip | metin (IPv4) | `10.99.136.182` | istemci adresi — **kişisel veri** | boş olabilir; birkaç IP trafiğin çoğu (çarpık) |
| yontem | metin | `GET` | HTTP yöntemi | boş olabilir |
| yol | metin | `/urun/342` | istenen yol | boş olabilir |
| durum | tamsayı | `200` | HTTP durum kodu | boş olabilir |
| bayt | tamsayı | `815` | yanıt boyutu | boş olabilir |
| sure_ms | ondalık | `70.4` | yanıt süresi (ms) | boş olabilir |
| ajan | metin | `curl/8.4` | User-Agent | boş olabilir |

Olay kimliği **yoktur** → tekrar, bütün alanların eşitliğiyle (toplu) veya değerin SHA-256'sıyla (akış) bulunur.
Tekrarlar baytı baytına aynıdır (üretici aynı değeri ikinci kez gönderir, oran %0,2).

## Boyut tablosu `s3://ham/boyut/log/ip_bilgisi.csv` (2.000 satır)

| Alan | Anlam |
|---|---|
| ip | IPv4 |
| ulke | TR / DE / NL / US |
| kurum_turu | ev / kurumsal / mobil / veri-merkezi |

## İşlenmiş tablo (`s3a://islenmis/log/` Parquet, `s3a://tablolar/log` Delta; bölüm: `tarih`)

| Alan | Kaynak | Not |
|---|---|---|
| zaman | `to_timestamp(olay_zamani)` | UTC zaman damgası; `olay_zamani` metni atılır |
| ip_takma | `sha256(tuz ‖ ip)` ilk 16 hex | KVKK takma ad; tuz `.gizli/ip_tuz`, depoda yok. Ham `ip` atılır |
| yontem, yol, durum, bayt, sure_ms, ajan | ham | kritik olmayan boşlar null kalır |
| ulke, kurum_turu | ip_bilgisi ile broadcast join | eşleşmeyen IP'de null |
| tarih | `to_date(zaman)` | UTC günü, bölüm sütunu |
| saat_tr | `hour(zaman + 3 saat)` | Türkiye saati (UTC+3, yaz saati yok) |
| yol_sablon | `/urun/123` → `/urun/{id}`, `/api/stok/7` → `/api/stok/{id}` | yüksek kardinaliteyi gruplamak için |
| ajan_bot | `ajan` içinde `bot` veya `curl` | bot tanımının bir parçası |

## Karantina (`s3a://tablolar/log_karantina`)

Kritik alanı (`olay_zamani`, `yol`, `durum`, ya da ayrıştırılamayan zaman) eksik olan ham satırlar + `neden` sütunu
(ör. `durum_yok`). Ham `ip` burada da atılır.

## Akış çıktıları

| Hedef | İçerik |
|---|---|
| `s3a://tablolar/akis_<etiket>/bronz` (Delta) | her Kafka mesajı + `kafka_bolum`, `kafka_ofset`, `olay_id`; watermark yok |
| `s3a://tablolar/akis_<etiket>/dakika_sayim` (Delta) | kesinleşmiş 1 dk pencerelerde tekil olay sayısı |
| ES `log-olaylar` | tekil olaylar, `_id = olay_id`, IP yerine `ip_ag` (/24) |
| ES `log-uyari` | 5 dk/30 s pencere: istek, hata_5xx, hata_orani, esik_asildi; `_id = pencere başı` |
| ES `log-yol-gecikme` | 1 dk × yol_sablon: istek, p95_ms, ort_ms |
