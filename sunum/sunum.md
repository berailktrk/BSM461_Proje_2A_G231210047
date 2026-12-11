# Sunum taslağı — Şablon 1: Web log analitiği (G231210047, 2A)

Yönerge 8.2: 10 dk sunum + 2 dk soru, her üye en az bir bölüm. Konuşmacı dağılımı önerisi: **B** = Bera, **A** = Alaaddin.

---

## Slayt 1 · Omurga şeması (0:00–2:00) · B
- Görsel: `analiz/grafikler/mimari.png`
- Üst sıra (akış): üretici → Kafka `web-loglari` (6 bölüm, anahtar ip) → Spark Structured Streaming (5 sorgu, tetik 5 s,
  watermark 3 dk) → Elasticsearch + Delta bronz → Kibana.
- Alt sıra (toplu): S3 ham JSON (14 gün, 3 M olay) → Spark ETL (karantina, tekrar, IP takma adı, broadcast join) →
  Parquet + Delta → analiz.
- Tek cümle: "Ham kopya hiçbir zaman olay atmıyor; sayım ve uyarı watermark'la, ham kopya watermark'sız."

## Slayt 2 · Karar 1: çıplak Parquet değil Delta (2:00–3:30) · A
- Deney: 17,95 M satırlık üzerine yazma, hedef klasör ilk değiştiğinde SIGKILL.
- Sonuç tablosu: Delta okunur (eski sürüm, 17.953.404 satır) ↔ Parquet **okunamaz, 0 dosya**.
- Neden: overwrite önce siler sonra yazar; S3'te atomik rename yok. Delta'da commit `_delta_log`'a düşmeden sürüm değişmez.
- Dürüstlük notu: ilk üç deneme yanlış anda kesti (geçersiz, saklandı).

## Slayt 3 · Karar 2: uyarı eşiği ve tamamlanmış pencere (3:30–5:00) · B
- Görsel: `analiz/grafikler/g5-esik-dagilim.png`
- 40.320 pencere, 14 gün: 0,18 → 14/14 gün, 0 yanlış alarm; 0,15 → 17, 0,12 → 220.
- `update` kipinde yarım pencere yanlış alarm üretti → uyarı yalnızca tamamlanmış pencerede.
- Gereksiz tekilleştirme kaldırıldı: uyarı durumu 1,08 M → 17 satır, p95 11,2 s → 6,5 s.

## Slayt 4 · Canlı gösterim (5:00–7:00) · A
- Kibana `pano-web-log`: dakikalık istek, 5 dk 5xx oranı, uyarı sayısı (yenileme 10 s).
- Komutlar: akış işi + `uretici.py --hiz 6000`. Aksarsa yedek ekran kaydı.
- Görsel: `analiz/grafikler/g8-patlama-uyari.png`
- 2026-12-08 12:00Z gerçek patlama: 28 pencerenin hepsi yakalandı, ilk uyarı pencere sonundan p50 1,6 s, max 4,8 s.
- 9,0 M olay, Kafka = bronz: kayıp 0, çift 0. Akış başlangıç penceresinde 1 yanlış alarm (dürüstlük notu).

## Slayt 5 · Nerede kırılır? (7:00–9:00) · B ve A
| Deney | Sonuç |
|---|---|
| Akış işi SIGKILL, 20 s sonra yeniden | kayıp 0, çift 0 (480.993 mesaj) |
| Kafka 30 s kapalı | **kit üreticisi çöktü** (BufferError); ulaşan 114.226 mesaj kayıpsız |
| S3 30 s kapalı | iş ölmedi, devam etti; kayıp 0 |
| Tepe 12.000/s hedef (gerçek ~9.200/s) | yetişti; tetikleme p95 6,7 s → 5 s garanti değil |
| Watermark: %30 geç, ≤ 6 dk | %9,7 sayımdan düştü — bronzda duruyor |

## Slayt 6 · Analizden bir bulgu (9:00–10:00) · A
- Görsel: `analiz/grafikler/g3-gun-saat-hata.png`
- 5xx sorunu yola değil zamana bağlı: yollar arasında oran %6,2–6,5; her gün tek saatte 10 dakika ~%80 hata, saat her gün
  değişiyor → sabit saatli kural değil kayan pencere.
- Trafiğin %75,8'i bot ve insanla aynı günlük deseni izliyor.

## Olası sorular (hazırlık)
- *Neden watermark 3 dk?* Kart: geç olay ≤ 2 dk; +1 dk pay. Deney: ≤ 2 dk gecikmede %30 geç oranında bile kayıp 0.
- *Neden 6 bölüm?* Tepe 2,15 MB/s tek bölümü zorlamaz; paralellik 1/2/3/6 tüketiciye bölünür; en büyük IP %24,5 → bölüm
  artırmak çarpıklığı çözmez.
- *Tam bir kez nerede?* Bronz: checkpoint + Delta idempotent commit (ölçüldü). ES: en az bir kez + `_id = olay_id`.
- *KVKK?* IP → tuzlu SHA-256 takma ad, tuz depoda yok; ES'te yalnızca /24 önek.
