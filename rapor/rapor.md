# BSM 461 Büyük Veriye Giriş — Dönem Projesi Raporu

## 1. Kapak

| | |
|---|---|
| Ders | BSM 461 Büyük Veriye Giriş · 2026-27 Güz |
| Grup kodu · şube | G231210047 · 2A |
| Üyeler | Bera İbrahim İLKTÜRK, Alaaddin AY |
| Şablon | Şablon 1 — Web log analitiği (`--sablon log`) |
| Depo | https://github.com/berailktrk/BSM461_Proje_2A_G231210047 |
| Teslim commit kimliği | etiket `teslim` (`git rev-parse teslim`) |

**Senaryo kartı** (`kanit/senaryo.txt`, `senaryo.py --grup G231210047 --sablon log`):

| Koşul | Değer |
|---|---|
| Sistem | bir e-ticaret sitesi |
| Ortalama hız | saniyede 6.000 istek |
| Tepe yük | en yoğun saatte ortalamanın 2 katı |
| Uyarı süresi | akış sorusunun cevabı en geç 5 saniyede |
| Geç veri | olayların %1'i en fazla 2 dakika geç |
| Kayıp sınırı | geç kalıp atılan en fazla %0,1 |
| Saklama | ham veri 30 gün |
| Servis sorgusu | p99 en fazla 2000 ms |

## 2. Özet

**Sorular.** Akış: (A1) Son 5 dakikada 5xx oranı eşiği aşıyor mu? (A2) Şu dakikada en yavaş yollar hangileri (p95 süre)?
Toplu: (T1) Günün saatine göre trafik nasıl değişiyor ve bunun ne kadarı bot? (T2) En çok 5xx üreten yollar hangileri,
hata günün hangi saatinde patlıyor?

**Kurulan sistem.** Kitin üreticisi → Kafka (6 bölüm, anahtar `ip`) → Spark Structured Streaming (5 sorgu) → Delta
(kayıpsız bronz kopya ve dakikalık sayım) + Elasticsearch → Kibana panosu. Yan kolda S3'teki 14 günlük 3 milyon ham
olay → Spark toplu ETL (karantina, tekrar ayıklama, IP takma adı, boyut join) → tarih bölümlü Parquet ve Delta.

**En önemli üç bulgu.**
1. Akış uyarısının eşiği veriden seçildi: 5 dk pencerede 5xx oranı > 0,18, 14 günlük geçmişte her günün patlamasını
   yakalıyor ve 40.320 pencerede 0 yanlış alarm veriyor; 0,15'te 17, 0,12'de 220 yanlış alarm (§8.3).
2. Çıplak Parquet'e üzerine yazma yarıda öldürülünce tablo okunamaz hâle geldi (0 dosya); aynı deneyde Delta eski
   sürümüyle okunur kaldı (§5.3). Akış hattında yeniden başlatma, Kafka ve S3 kesintisi, tepe yükte bronz tabloda
   kayıp 0, çift yazım 0 ölçüldü; kırılan tek parça kitin üreticisiydi (§11).
3. Trafiğin %75,8'i bot (ajan imzası ya da veri merkezi IP'si); ilk 10 IP trafiğin %58,5'ini üretiyor. Bu çarpıklık hem
   Kafka bölümlerinde (en dolu/ort 2,63) hem Spark'ta (3,37) ölçüldü (§6).

## 3. Mimari

![Şekil 1. Doldurulmuş omurga şeması (analiz/mimari.py).](../analiz/grafikler/mimari.png)

| Kutu | Bileşen (sürüm) | Görev |
|---|---|---|
| Olay kaynağı | kit üreticisi `uretici.py` (değiştirilmedi) | web isteği olayları, acks=all, idempotent üretici |
| Kuyruk | Apache Kafka 4.0 (KRaft, tek düğüm) | `web-loglari`, 6 bölüm, anahtar `ip`, 7 gün saklama |
| Akış işleme | Spark 3.5.3 Structured Streaming + Delta 3.2.1 | bronz, dakika sayımı, ES olay yazımı, 5xx uyarısı, yavaş yol |
| Servis/arama | Elasticsearch 8.15.3 | `log-olaylar`, `log-uyari`, `log-yol-gecikme` |
| Sunum | Kibana 8.15.3 | `pano-web-log` (kodla kurulur: `araclar/kibana_kur.py`) |
| Ham depolama | SeaweedFS 4.48 (S3 uyumlu) | `ham/log/tarih=*/` JSON satırları |
| Toplu işleme | Spark 3.5.3 (`local[*]`) | ETL → `islenmis/log` Parquet, `tablolar/log` Delta |

**Tablo 1. Garanti tablosu (Z0).** Her ok için kopya, sıra ve ağ bölünmesinde davranış.

| Ok | Kopya (kit ↔ üretim) | Sıra | Bölünmede / kesintide | Teslim |
|---|---|---|---|---|
| Üretici → Kafka | RF=1 ↔ RF=3, `min.insync.replicas=2` | aynı `ip` aynı bölümde → IP başına sıralı | broker yokken üretici yerel kuyruğa yazar; kuyruk dolunca **kit üreticisi çöktü** (§11) | acks=all + idempotent: oturum içinde kopyasız; uygulama düzeyindeki %0,2 tekrar ayrıca gelir |
| Kafka → Spark | Kafka'daki kopya; ofset checkpoint'te (S3) | bölüm içinde korunur, bölümler arası yok | Kafka 30 s durunca akış işi bekledi, sonra devam etti, kayıp 0 | en az bir kez okuma; tekrar okunan batch aşağıdaki hedeflerde etkisiz |
| Spark → Delta bronz | S3 tek düğüm ↔ çoğaltmalı küme | olay zamanına göre değil, varış sırası | S3 30 s durunca iş ölmedi, S3 dönünce yazdı | **tam bir kez**: checkpoint + Delta'nın batch kimliğiyle idempotent commit'i (ölçüldü: çift 0) |
| Spark → ES | 1 parça, 0 kopya ↔ ≥1 kopya | yok (belge deposu) | ES yokken batch hata verir, sorgu yeniden dener | en az bir kez + `_id = olay_id` → aynı olay tek belge |
| S3 ham → Spark toplu | — | — | — | Delta yazımı atomik; çıplak Parquet değil (§5.3) |
| ES → Kibana | — | — | ES yoksa pano boş | okuma |

**Kitin sadeleştirmeleri ↔ üretim:** Kafka tek düğüm RF=1 ↔ 3 broker RF=3; S3 tek düğüm ↔ çoğaltmalı/silme kodlu küme;
Spark `local[*]` (sürücü ve yürütücüler aynı JVM) ↔ YARN/Kubernetes kümesi; ES tek düğüm 0 kopya ↔ ≥3 düğüm ≥1 kopya;
güvenlik kapalı ↔ TLS + SASL + IAM. Docker Desktop tek makine olduğundan "düğüm kaybı" denenemez; denenen kesintiler
kapsayıcının durdurulmasıdır (§11).

## 4. Ölçek ve eşik kararı

Olay başına boyut ölçüldü: 3.000.000 ham JSON satırı 538,1 MB → **179,4 B/olay** (`bicim_boyut/json_ham`).

| | Hesap | Sonuç |
|---|---|---|
| Günlük ham | 6.000 olay/s × 179,4 B × 86.400 s | 93,0 GB/gün |
| Saklanan ham (30 gün) | 93,0 GB × 30 | 2,79 TB |
| Tepe giriş hızı | 12.000 olay/s × 179,4 B | 2,15 MB/s |
| Parquet (ölçülen oran %9,3) | 2,79 TB × 50,2/538,1 | ≈ 260 GB |
| 10× | 60.000 olay/s | 930 GB/gün, 27,9 TB ham |
| 100× | 600.000 olay/s | 9,3 TB/gün, 279 TB ham |

**Karar.** Bugünkü hız tek bir güçlü makinenin disk ve CPU'suna sığar: 2,15 MB/s giriş tek diskin çok altında; 260 GB
Parquet tek diske sığar. Ancak 2,79 TB ham JSON'un 30 gün tutulması ve tek düğümün arızasında verinin kaybolması tek
makineyi riskli kılar: ilk tıkanan **depolama dayanıklılığıdır**, CPU değil. Tek makinede 3 milyon olayın tüm ETL'i
17,2 s (Parquet yazma) + 8,5 s (Delta) sürdü; DuckDB aynı Parquet üzerinde Spark'tan hızlı (§7.3). 10× ölçekte ham
veri (27,9 TB) tek makineye sığmaz → dağıtık nesne deposu; 100× ölçekte (9,3 TB/gün) işleme de tek makineyi aşar →
Spark kümesi ve çok düğümlü Kafka. Tasarım ortalamaya değil tepeye (12.000/s) göre yapıldı; tepe yük deneyi §11'de.

## 5. Depolama

### 5.1 Dosya biçimi (Z2)

| Biçim | Boyut | Dosya | Aynı sorgu (3 tekrar ortancası) |
|---|---|---|---|
| JSON satırları (ham) | 538,1 MB | 14 (ort. 38,4 MB) | 1,01 s |
| Parquet snappy, tarih bölümlü | 50,2 MB | 14 (ort. 3,6 MB) | 0,22 s |

Sorgu: "5xx veren istekleri yola göre say" (`is/bicim_log.py`). Parquet 10,7 kat küçük ve 4,6 kat hızlı. Nedeni planda
görülüyor (`kanit/explain-3-t2-hata-yollari.txt`): `ReadSchema: struct<durum:int,yol_sablon:string>` yalnızca iki
sütun okunur; `PushedFilters: [IsNotNull(durum), GreaterThanOrEqual(durum,500)]` filtre Parquet okuyucusuna iner ve
satır grubu istatistikleriyle atlanabilir. JSON'da her satır baştan sona ayrıştırılır.

| Kodek | Boyut | Yazma | Okuma (aynı sorgu) |
|---|---|---|---|
| snappy | 50,2 MB | 4,70 s | 0,19 s |
| zstd | 42,1 MB | 4,48 s | 0,24 s |
| gzip | 42,3 MB | 5,22 s | 0,16 s |

![Şekil 2. Biçim ve kodeklere göre boyut.](../analiz/grafikler/g6-bicim-boyut.png)

**Karar: snappy.** zstd %16 daha küçük, ama okumalar 0,16–0,24 s aralığında birbirine yakın ve bu farklar tek
makinede gürültü düzeyinde. 50 MB'lık tabloda boyut farkı önemsiz; Spark'ın varsayılanı olan snappy ile kalmak
yapılandırma riskini azaltır. Saklama maliyetinin önemli olduğu üretim ölçeğinde (≈260 GB/30 gün) zstd seçilmeli.

### 5.2 Nesne deposu ve dizin düzeni (Z4)

Düzen: `s3://ham/log/tarih=YYYY-MM-DD/parca-*.jsonl` → `s3://islenmis/log/tarih=*/part-*.parquet` → Delta
`s3://tablolar/log/`. **Bölüm sütunu `tarih`**: sorgular gün aralığıyla filtrelenir ve bölüm budaması çalışır;
14 bölüm × 1 dosya (ort. 3,6 MB). Saat bölümü 336 dosyaya, ort. 150 KB'a düşerdi → küçük dosya sorunu ve listeleme
maliyeti. 3,6 MB da hedeflenen 128 MB–1 GB aralığının altında; günde 93 GB'lık üretim ölçeğinde ise doğal olarak
büyük dosyalar oluşur. Nesne deposunda dizin yoktur, önek listelenir; her listeleme bir ağ çağrısıdır. Atomik
yeniden adlandırma da yoktur: Spark'ın "geçici klasöre yaz, sonra taşı" yöntemi S3'te kopyala+sil olur. Bunun sonucunu
§5.3'teki deney gösteriyor.

### 5.3 Tablo biçimi: Delta (Z7)

İkinci yazma: kritik olmayan `yontem` alanı boş gelen 794 kayıt `UPDATE` ile `BILINMIYOR` yapıldı
(`kanit/delta-gecmis.txt`). Sürüm 1'de boş `yontem` 0, `versionAsOf 0` ile okununca yine 794. Bedel: 794 satırlık
güncelleme 14 dosyanın (50,2 MB) tamamını yeniden yazdı (`numCopiedRows 2.991.440`) — yazarken kopyalama
(copy-on-write) maliyeti. Silme vektörleri açık olsaydı yalnızca işaret yazılırdı.

**Yarıda kesme deneyi** (`testler/kesme_deneyi.sh`, `kanit/kirilma-deneyi-atomik-yazma.txt`). Temiz tablo 6 kez
çoğaltılıp (17,95 M satır) önce Delta'ya, sonra çıplak Parquet klasörüne üzerine yazıldı; ikinci yazma hedef klasör ilk
kez değiştiği anda SIGKILL ile öldürüldü:

| Hedef | Kesmeden sonra | Okunabilir mi | Satır |
|---|---|---|---|
| Delta | eski sürüm 1, 248 dosya (yarım yazılanlar sahipsiz) | evet | 17.953.404 (eski sürüm) |
| Çıplak Parquet | 0 dosya | **hayır** (`UNABLE_TO_INFER_SCHEMA`) | — |

Neden: Spark'ın `overwrite` işlemi çıplak klasörde önce eski dosyaları siler, sonra yenilerini yazar. Arada ölen iş tabloyu
boş bırakır. Delta'da yeni dosyalar yazılsa bile `_delta_log`'a commit düşmeden sürüm değişmez. Sahipsiz dosyaları
`VACUUM` temizler. Bu sonucun ilk üç denemesi geçersizdi ve ayrı dosyalarda saklandı: kesme JVM açılışında geldi,
SIGINT etkileşimsiz bash'te yok sayıldı, kesme shuffle sırasında geldi (`kanit/...-gecersiz-*.txt`).

## 6. Bölümleme, çoğaltma, tutarlılık

**Tablo 2. Aday bölüm anahtarları** (2.992.234 temiz satır, 8 bölüme hash; `is/bolum_log.py`).

| Aday | Farklı değer | En büyük anahtarın payı | En dolu ÷ ortalama |
|---|---|---|---|
| ip_takma | 2.001 | %24,5 | 3,37 |
| yol_sablon | 13 | %38,4 | 3,89 |
| yol | 1.011 | %5,2 | 1,66 |
| tarih | 14 | %7,1 | 2,29 |
| saat_tr | 24 | %8,0 | 1,71 |

`tarih` ve `saat_tr` dengeli değerlere sahip ama az sayıda anahtar 8 kovaya hash ile düşünce çakışma oluşuyor (14
anahtardan 2 kova boş); bu çarpıklık değil, az anahtar sorunu. `ip` gerçek sıcak nokta: ilk 10 IP trafiğin %58,5'i.

**Tuzlama** (anahtar = ip + rastgele 0..7): en dolu/ort 3,37 → 1,43. Ama groupBy süresi 0,12 s → 0,24 s (3 tekrar
ortancası, AQE kapalı) arttı: tuzlama ikinci bir toplama aşaması ekler (`kanit/explain-4-tuzlama.txt`'te 8
HashAggregate), 3 M satırda dengesizliğin bedeli bu ek aşamadan küçük. **Karar:** toplu hatta tuzlama kullanılmadı;
ölçek 10× büyüyüp en dolu görev diğerlerini bekletmeye başladığında açılmalı.

**Kafka bölümleri.** Kart hızı tepe 12.000 olay/s = 2,15 MB/s. Bu hız tek bölümün yazma kapasitesini zorlamaz;
bölüm sayısını belirleyen tüketici paralelliğidir: Spark her Kafka bölümünü bir görevle okur. 6 bölüm 1, 2, 3 ve 6
tüketiciye eşit bölünür ve tepe yük deneyinde (~9.200 olay/s) akış işi geride kalmadan yetişti (§11). Anahtar `ip`
olduğundan en dolu bölüm ortalamanın 2,63 katı (1.082.162 mesajlık koşuda bölümler 271.540 … 61.283); bölüm sayısını
artırmak en büyük IP'nin payını (%24,5) bölemez. Bölüm başına tüketici kapasitesi ayrıca ölçülmedi.

**Tekrarlar.** Üretici olayların %0,2'sini aynı baytlarla iki kez gönderir; olay kimliği yoktur. Toplu hatta bütün
alanların eşitliğiyle 6.075 tekrar atıldı (6.076. tekrar kirli olduğu için karantinada; `kanit/test-sonuclari.txt` T2).
Akışta `olay_id = sha256(değer)`; ES'te `_id = olay_id` olduğundan tekrar tek belge kalır, dakika sayımında
`dropDuplicatesWithinWatermark` kullanılır. Bir olay iki kez sayılsaydı 5xx oranı değişmezdi (pay ve payda birlikte artar)
ama istek sayıları %0,2 şişerdi. Meşru iki özdeş istek (aynı milisaniye, aynı IP, aynı yol) da tek sayılır; olay kimliği
olmadan bu ayrım yapılamaz.

**CAP / PACELC.** Ağ bölünmesinde sistem için iki farklı seçim var. Ham veri yolu (üretici → Kafka) **tutarlılığı**
seçmeli: üretimde `acks=all` + `min.insync.replicas=2` ile çoğunluk erişilemezse yazma reddedilir (PC); bölünme yokken
de onay beklemenin gecikmesi kabul edilir (EC). Arama/pano katmanı (ES) **erişilebilirliği** seçer: birkaç saniye eski
pano, olmayan panodan iyidir (PA/EL). Delta tablosu S3'ün güçlü tutarlılığına ve tek yazar varsayımına dayanır (PC/EC).
Kitte her şey tek düğüm olduğundan bölünme denenemedi; kesinti deneyleri §11'de.

## 7. Toplu hat

### 7.1 Akış (Z5)

`is/toplu_log.py`: ham JSON (açık şema, `PushedFilters: [IsNotNull(olay_zamani), IsNotNull(yol), IsNotNull(durum)]`)
→ kritik alanı eksik satırlar karantinaya (1.691) → tam eşitlikle tekrar ayıklama (6.075) → `ip_bilgisi` (2.000 satır)
ile **broadcast join** (`kanit/explain-1-etl.txt`: `BroadcastHashJoin`, büyük tarafta shuffle yok) → IP → tuzlu
SHA-256 takma ad, ham `ip` atılır → `tarih` bölümlü Parquet (17,2 s) ve Delta (8,5 s). Sorgular ayrı işte
(`is/sorgular_log.py`): ETL bir kez çalışır, sorgular Delta'yı defalarca okur.

### 7.2 Performans kararları (3 tekrar ortancası, 1 ısınma hariç; `is/perf_log.py`)

| Karar | Seçenek | Süre |
|---|---|---|
| Join stratejisi | broadcast | **0,65 s** |
| | sort-merge (`autoBroadcastJoinThreshold=-1`) | 1,12 s |
| Shuffle bölüm sayısı (AQE kapalı) | 200 (Spark varsayılanı) | 0,87 s |
| | 8 (kit) | 0,76 s |
| | 24 (Docker CPU sayısı) | 0,65 s |
| | 200 + AQE açık | **0,51 s** |

Broadcast join %42 daha hızlı: sort-merge planında iki taraf da anahtara göre karıştırılıp sıralanıyor
(`explain-5b`: 2 `SortMergeJoin`), broadcast'te 2.000 satırlık tablo her göreve kopyalanıyor (`explain-5a`). Shuffle'da
200 bölüm 3 M satır için çok fazla küçük görev üretiyor; AQE açıkken bunları birleştirerek en iyi sonucu verdi.
**Karar:** AQE açık (Spark 3.5 varsayılanı) bırakıldı; broadcast eşiği varsayılanda (10 MB) tutuldu, boyut tablosu
altında kalıyor.

Spark UI: `kanit/spark-ui-1-jobs.png`, `spark-ui-2-stages.png`, `spark-ui-3-gorev-dagilimi.png` (görev süresi dağılımı,
çarpıklık), `spark-ui-4-sql.png`.

### 7.3 Tek makine tabanı: DuckDB

Aynı Parquet üzerinde aynı iki sorgu: DuckDB 0,08 s ve 0,10 s, Spark 0,22 s ve 0,51 s (`analiz/duckdb_log.py`). Bu veri
boyutunda tek süreçli DuckDB Spark'ın görev planlama yükünü taşımaz. Spark'ın gerekçesi bu ölçekte hız değil, §4'teki
10×–100× büyüme ve akış hattıyla aynı motoru paylaşmak.

### 7.4 Toplu soruların cevabı

![Şekil 3. Saatlik trafik, insan ve bot (T1).](../analiz/grafikler/g1-saatlik-trafik.png)

**T1.** En yoğun saat TR 21:00 (14 günde 238.973 istek), en sakin 03:00. Trafiğin %75,8'i bot tanımına giriyor (ajan
imzası `bot|curl` ya da veri merkezi IP'si); yalnızca ajan imzasıyla %33,3. Bot oranı her saatte %75–76; botlar insan
trafiğiyle aynı günlük deseni izliyor.

![Şekil 4. 5xx oranı, gün × saat (T2).](../analiz/grafikler/g3-gun-saat-hata.png)

**T2.** Yollar arasında 5xx oranı neredeyse aynı (%6,2–6,5; en çok hata sayısı en çok istek alan `/urun/{id}`'de,
72.674). Belirleyici olan saat: her gün tek bir saatte oran %17,5–19,6'ya çıkıyor ve o saatin dakika dağılımında
ilk 10 dakikada oran ~%80 (Şekil 5). Patlama saati günden güne değişiyor (TR 17, 7, 23, 1, 2, 12, …); sabit saatli kural
işe yaramaz, akışta kayan pencere gerekir.

![Şekil 5. Patlama saatinin dakika dakika 5xx oranı.](../analiz/grafikler/g4-patlama-dakika.png)

## 8. Akış hattı

### 8.1 Konu ve üretici (Z8)

Konu `web-loglari`, 6 bölüm (gerekçe §6), anahtar `ip`, 7 gün saklama (`araclar/kafka_konu.py`). Üretici `acks=all` ve
idempotent: broker onayı tüm eşlerden gelir, yeniden denemede kopya oluşmaz. `acks=1` ile lider kaybında onaylanmış
mesaj kaybolabilir; tek düğümlü kitte fark görünmez, bu yüzden ayrıca ölçülmedi. Not: kitin üreticisi `--hiz` hedefinin
altında gönderir (saniyede bir uyuyan döngü): 6.000 hedefiyle 1.080.000 olay 208 s'de → **gerçek ~5.200 olay/s**.

### 8.2 Sorgular, pencere ve watermark

Beş sorgu tek uygulamada (`is/akis_log.py`), tetik 5 s:

| Sorgu | Ne | Watermark / durum | Çıktı ve teslim |
|---|---|---|---|
| bronz | her mesaj olduğu gibi | yok → geç olay da kaybolmaz | Delta, tam bir kez |
| dakika_sayim | 1 dk pencerede tekil olay | 3 dk + `dropDuplicatesWithinWatermark` | Delta (append, kesinleşmiş pencere) |
| es_olay | aranabilir olay | yok | ES, `_id = olay_id` |
| uyari (A1) | 5 dk / 30 s kayan pencerede 5xx oranı | 3 dk | ES `log-uyari`, konsol |
| yavas_yol (A2) | 1 dk × yol_sablon p95 süre | 3 dk | ES `log-yol-gecikme` |

**Watermark 3 dk:** kartta geç olaylar en fazla 2 dk; 1 dk pay. Daha uzun watermark daha çok durum tutar ve kesinleşmiş
sayımı geciktirir; daha kısası kartın geç olaylarını atar. Uyarı sorgusu `update` kipinde çalışır, bu yüzden pencere
kapanmadan ara sonuçlar yayınlanır. İlk sürümde bu, yarım pencerenin geçici yüksek oranından **yanlış alarm** üretti
(01:40'taki küçük patlamada oran 0,23). Düzeltme: uyarı yalnızca *tamamlanmış* pencerede verilir (pencere sonu − en son
olay zamanı ≤ 1 s) ve pencerede ≥ 50 istek olmalıdır.

**İlk sürümün yavaşlığı:** dört sorgu ayrı ayrı tekilleştirme yapıyordu; her sorgunun durumu ~1,08 M satıra çıktı. Tekilleştirme
yalnızca sayımın doğru olması gereken `dakika_sayim`'da bırakıldı (5xx oranı tekrardan etkilenmez, ES `_id` ile zaten tekil).
Uyarı sorgusunun durumu 1.080.016 → 17 satır; tetikleme süresi p50 8,1 s → 4,7 s, p95 11,2 s → 6,5 s
(`kanit/akis-ilerleme-v1-dort-tekillestirme.jsonl` ↔ `akis-ilerleme-ana.jsonl`).

### 8.3 Eşik: veriden seçildi

`analiz/esik_analizi.py` 14 günü 5 dk/30 s pencerelere böler (40.320 pencere) ve her eşik için yanlış alarmı (patlamayla
örtüşmeyen aşım) ve yakalanan gün sayısını sayar:

| Eşik | Eşiği aşan pencere | Yanlış alarm | Yakalanan gün |
|---|---|---|---|
| 0,10 | 1.331 | 933 | 14/14 |
| 0,12 | 615 | 220 | 14/14 |
| 0,15 | 400 | 17 | 14/14 |
| **0,18** | **371** | **0** | **14/14** |
| 0,25 | 345 | 0 | 14/14 |

0,18, 14 günün hepsini yakalayan en düşük sıfır yanlış alarmlı eşik (en erken uyaran). Bu eşik geçmiş veriye göre
seçildiği için yeni günlerde yanlış alarm çıkmayacağının garantisi değil; panoda oran eğrisi izlenmeli.

![Şekil 6. Pencere oranlarının dağılımı ve 0,18 eşiği.](../analiz/grafikler/g5-esik-dagilim.png)

### 8.4 Watermark deneyi (iki geç-veri oranı)

`testler/watermark_deneyi.sh`: her koşu 2.000 olay/s × 240 s (~481 bin mesaj), temiz konu ve checkpoint ile.
Ölçüm `is/akis_kontrol.py` K2: kapanmış pencerelerin kapsadığı tekil olay ↔ `dakika_sayim` toplamı; Spark'ın kendi
"geç atılan" sayacıyla çapraz denetlendi.

| Koşu | Geç oranı / en fazla gecikme | Kafka = bronz | Watermark'ın dışarıda bıraktığı |
|---|---|---|---|
| wm_kart | %1 / 2 dk (kart) | 480.973 | 0 |
| wm_gec30 | %30 / 2 dk | 481.026 | 0 |
| wm_gec30_6dk | %30 / 6 dk | 480.985 | **46.503 olay (%9,7)** (K2: 46.396) |

Gecikme watermark'ın (3 dk) altında kaldıkça oran %30'a çıksa da kayıp 0: kartın %0,1 sınırı tutuyor. Gecikme watermark'ı
aşınca sayımdan düşen pay kartın 97 katı. Atılan olaylar bronz tabloda duruyor; günlük toplu iş dakika sayımını bronzdan
yeniden hesaplayarak düzeltebilir (lambda yaklaşımı). **Ölçümün sınırı:** K2 yalnızca kapanmış pencereleri kapsar; üretici
durunca watermark ilerlemediği için son ~3 dakika açık kalır (ilk koşuda 481 bin olayın 69.511'i kapsandı). K2'deki %32,6
oranı yalnızca kapanmış pencerelere göredir; tüm olaylara göre oran Spark sayacından %9,7'dir.

### 8.5 Gecikme ve kart hedefi

| Sorgu | Tetikleme süresi p50 | p95 | Koşu |
|---|---|---|---|
| uyari | 4,7 s | 6,5 s | ana, ~5.200 olay/s, 1,08 M |
| es_olay | 2,6 s | 4,4 s | ana |
| yavas_yol | 3,4 s | 4,6 s | ana |
| uyari | 5,6 s | 6,7 s | tepe, ~9.200 olay/s, 1,44 M |

Bir olay en kötü (tetik aralığı + tetikleme süresi) sonra uyarıya yansır: ~5 + 6,5 ≈ 11,5 s. Bu üst sınırla **kartın
5 s uyarı hedefi bu tek makinede garanti edilemiyor**; aşağıdaki canlı patlama ölçümünde ise gerçekleşen gecikme 5 s'nin
altında kaldı. Garantinin önündeki nedenler: beş sorgu aynı sürücüyü ve 24 çekirdeği paylaşıyor; her batch Delta commit'i ve ES
toplu yazımı içeriyor. Seçenekler: tetiği 1–2 s'ye indirmek (daha çok küçük Delta commit'i), uyarı sorgusunu ayrı
uygulamaya almak, kümede ayrı yürütücüler.

**Canlı patlama ölçümü.** Üreticinin patlama saati tarih ve tuzdan hesaplanıyor; 2026-12-08 için TR 15:00, yani UTC
12:00–12:10. Akış işi ve üretici 11:50:02Z'de başlatıldı (`testler/patlama_olcumu.sh`; günlük `kanit/patlama-olcumu.txt`).
Üretici `--hiz 6000 --sure 1500` ile 9.000.000 olay bastı; bu 2.044 s sürdü, yani gerçekleşen hız ~4.400 olay/s.
Kafka'da 9.017.931 mesaj var, bronzda da 9.017.931 satır ve 9.017.931 farklı (bölüm, ofset): **kayıp 0, çift 0**. Kapanmış
pencerelerdeki 7.875.892 olayın watermark'la atılanı 0.

Uyarı sorgusu `update` kipinde olduğu için aynı pencere, geç olaylar geldikçe (≤ 2 dk) yeniden yayınlanıyor: 692 uyarı
satırı 28 farklı pencereye ait. Bu tekrar basımların pencere sonundan gecikmesi 121 s'ye kadar çıkıyor; bu, kartın 2 dk
geç verisinin beklenen sonucu. Uyarının değeri pencerenin **ilk** basılışıdır (`analiz/patlama_uyari.py`,
`kanit/patlama-uyari.txt`; akış günlükleri `kanit/akis-*-patlama.*`):

| Ölçü (28 pencere) | p50 | p95 | max |
|---|---|---|---|
| Pencere sonundan ilk uyarıya | 1,6 s | 3,7 s | 4,8 s |
| `uyari` tetikleme süresi (406 batch) | 4,5 s | 7,1 s | 9,6 s |

![Şekil 7. Canlı patlamada eşiği aşan pencereler ve ilk uyarı gecikmesi (gri: akış başlangıç penceresi).](../analiz/grafikler/g8-patlama-uyari.png)

Patlama 12:00'de başladı. İlk uyarı 11:56–12:01 penceresi için 12:01:02'de geldi (oran 0,190). Patlamadan uyarıya
~62 s geçti; bunun ~60 s'si pencere tasarımından geliyor. 5 dk pencerede %80'lik patlamanın oranı 0,18'i ancak ~1 dk
sonra aşıyor. Tamamen patlama içindeki 11 pencerenin oranı 0,800 çıktı, 12:09–12:14 penceresinden sonra oran eşiğin
altına indi. Ölçülen 28 pencerenin hepsinde ilk uyarı 5 s içinde geldi; tetikleme p95'i 7,1 s olduğu için bu bir
garanti değil, bu koşunun gözlemi.

**Yanlış alarm.** İlk uyarı patlamadan önce, 11:46–11:51 penceresinde (oran 0,229, 78.216 istek) basıldı. Bu pencere
akış başladıktan sonraki ilk pencere ve yalnızca ~13 s'lik veri içeriyor. Son olayı pencere sonuna 1 s'den yakın olduğu
için "tamamlanmış" sayıldı ve 50 istek alt sınırını da geçti. Yüksek oranın kaynağını bu ölçümle ayıramadık. Düzeltme
önerisi: akış başlangıcından önce açılan pencerelerde uyarı verme, ya da istek alt sınırını beklenen pencere hacmine bağla.

## 9. Servis deposu ve arama / pano

### 9.1 Erişim deseni (Z6)

| Erişim | Sıklık | Sorgu | Sınır |
|---|---|---|---|
| Pano: dakikalık istek, 5xx oranı, uyarı sayısı | 10 s'de bir (pano yenileme) | `date_histogram` + filtre | p99 ≤ 2000 ms |
| Olay arama (ajan, yol) | olay incelemesinde, elle | tam metin + terim filtresi | p99 ≤ 2000 ms |
| Yavaş yol listesi | dakikada bir | terms + max | p99 ≤ 2000 ms |

**Neden Elasticsearch:** sorgular hem tam metin (ajan alanında "googlebot") hem yol hiyerarşisi hem zaman aralıklı
toplama; şablon ES'i zorunlu tutuyor. Veri modeli: üç indeks; `dynamic: strict` (beklenmeyen alan yazmayı reddeder,
şema sessizce şişmez); `yol` keyword + `yol.parca` (`path_hierarchy`: `/urun/34` → `/urun`, `/urun/34`); `ajan` text +
`ajan.ham` keyword; IP yerine `ip_ag` (/24). **Shard anahtarı riski:** kitte 1 parça. Üretimde günlük zaman indeksleri
(`log-olaylar-2026.12.08`) ve varsayılan `_id` yönlendirmesi; `ip` ile yönlendirme yapılsaydı %24,5'lik IP tek parçayı
sıcak noktaya çevirirdi.

**Ölçülen gecikme** (`analiz/es_sorgular.py`, 5 ısınma + 200 tekrar, istemci gidiş-dönüş; canlı patlama koşusunun
sonunda, `log-olaylar` ~8,9 M belgeyken; `kanit/es-sorgular.txt`):

| Sorgu | p50 | p99 | max | ES `took` p99 |
|---|---|---|---|---|
| `arama_bot_urun` (googlebot + `/urun`) | 17,6 ms | 22,0 ms | 22,1 ms | 20 ms |
| `toplama_5xx_yol` (yol başına 5xx, ort. süre) | 1,8 ms | 6,7 ms | 7,4 ms | 3 ms |
| `pano_dakikalik` (son 30 dk, 1 dk histogram) | 39,0 ms | 76,8 ms | 89,4 ms | 66 ms |

Üç sorgu da kartın 2000 ms sınırının çok altında. En yavaşı pano sorgusu.

### 9.2 Pano (Z9)

`araclar/kibana_kur.py` 3 veri görünümü, 6 görselleştirme ve `pano-web-log` panosunu kodla kurar (elle tıklanmış
pano yeniden üretilemez): dakikalık istek, 5 dk 5xx oranı, eşiği aşan tamamlanmış pencere sayısı, durum kodu dağılımı,
en yavaş yollar (p95), en çok istek atan ajanlar. Yenileme 10 s, kaynak ES.

![Şekil 8. Kibana panosu, canlı patlama aralığı 11:45–12:30Z (zaman serisi panelleri headless ekran görüntüsünde çizilmedi; aynı veri Şekil 7'de).](../kanit/kibana-patlama.png)

## 10. Veri kalitesi ve bulgular

**KVKK notu.** `ip` kişisel veri sayılabilir: bir haneye ya da kişiye bağlanabilir. `ajan` tek başına kimlik değildir,
ancak IP ile birleşince parmak izi olur. Yapılanlar: toplu hatta IP → `sha256(tuz ‖ ip)` ilk 16 karakter; tuz depoda yok
(`.gizli/`, `.gitignore`), ilk çalıştırmada üretilir. Ham `ip` işlenmiş tablolarda, karantinada ve ES'te yok; ES'e
yalnızca /24 ağ öneki yazılır (`kanit/test-sonuclari.txt` T4, T5). Kalan risk: takma ad geri döndürülemez değildir —
tuzu bilen IP uzayını (2³²) tarayabilir; tuz bir anahtar gibi korunmalı. /24 öneki küçük ağlarda kuruma bağlanabilir.
Saklama: ham veri 30 gün (kart), sonra silinmeli; işlenmiş tablolar takma adla tutulur.

**Tablo 3. Kirli veri** (3.000.000 ham satır, `kanit/olcumler.csv` `kirli_veri`).

| Durum | Satır | Ne yapıldı |
|---|---|---|
| Kritik alan eksik (olay_zamani / yol / durum) | 1.691 | karantina (neden sütunuyla) |
| Birebir tekrar | 6.075 | atıldı (+1 tekrar kirli, karantinada) |
| Boş ip / yontem / bayt / sure_ms / ajan | 810 / 796 / 884 / 856 / 881 | null bırakıldı (kritik değil); `yontem` sonra Delta UPDATE ile işaretlendi |
| Temiz | 2.992.234 | Parquet + Delta |

Testler (`testler/test_veri_kalitesi.py`, 6/6 geçti): satır hesabı tutuyor, tekrar farkı açıklanıyor, temiz tabloda boş
kritik alan ve birebir tekrar yok, ham IP yok, takma ad çakışması yok, Parquet = Delta.

**Bulgular.** (1) Şekil 3: trafiğin dörtte üçü bot ve günlük desen insan trafiğiyle aynı → botlar bir zamanlayıcıyla
değil, sitenin yoğun saatlerinde çalışıyor. (2) Şekil 4–5: 5xx sorunu yola değil zamana bağlı; günde bir kez, 10 dakika,
~%80 hata; saati değişiyor. (3) Şekil 2: Parquet ham verinin %9,3'ü.

## 11. Bu sistem nerede kırılır?

**Tablo 4. Kırılma noktaları ve denenenler.**

| # | Kırılma noktası | Ne görülür | Denendi mi | Sonuç | Ne yapılmalı |
|---|---|---|---|---|---|
| 1 | Akış işi çöker (SIGKILL) | batch'ler durur | evet | 20 s sonra aynı checkpoint'le devam; 480.993 mesaj = bronz, kayıp 0, çift 0; ES 480.000 = tekil olay | checkpoint S3'te; süreç yöneticisi otomatik yeniden başlatsın |
| 2 | Kafka 30 s durur | üretici bağlanamaz | evet | **kit üreticisi `BufferError: Local: Queue full` ile çöktü**; 360.000 hedeften 114.226 mesaj Kafka'ya ulaştı; ulaşanların hepsi bronzda (kayıp 0, çift 0) | üretici kuyruk dolunca beklemeli/yeniden denemeli; üretimde RF=3 |
| 3 | S3 30 s durur | checkpoint ve Delta yazılamaz | evet | akış işi ölmedi, S3 dönünce devam etti; 360.743 = bronz, kayıp 0, çift 0 | — |
| 4 | Tepe yük (hedef 12.000/s) | batch'ler uzar | evet | gerçek ~9.200/s (1,44 M / 157 s); kayıp 0, çift 0; uyarı p95 6,7 s, es_olay p95 5,5 s | tetikleme p95 5 s'yi aşıyor; canlı patlamada ilk uyarı max 4,8 s (§8.5) |
| 5 | Çok sayıda Parquet yazıcısı, 1 GB sürücü | OOM | evet (kaza) | 24 eşzamanlı yazıcı 1 GB sürücüyü OOM'a soktu (`kanit/kirilma-deneyi-oom-1g-24yazici.txt`) | `--driver-memory 3g --master local[8]` |
| 6 | Yazma ortasında çökme | yarım tablo | evet | çıplak Parquet okunamaz, Delta eski sürüm (§5.3) | Delta |
| 7 | Gecikme watermark'ı aşar | sayım eksik | evet | %9,7 sayımdan düştü (§8.4) | bronzdan toplu düzeltme |
| 8 | Sıcak IP | tek bölüm/görev yavaş | ölçüldü | Kafka 2,63, Spark 3,37 en dolu/ort | tuzlama (§6), bileşik anahtar |
| 9 | ES düğümü kaybı | arama ve pano yok | hayır (tek düğüm) | — | ≥3 düğüm, ≥1 kopya |

Deney günlüğü: `kanit/kirilma-deneyi-akis.txt`. Bu günlükte iki geçersiz deneme de var. Birincisinde Windows oturumu
kapanınca Docker durdu. İkincisinde betiğin Kafka bekleme komutu Git Bash yol dönüşümüne takıldı. İkisi de baştan koşuldu.
Her deneyden sonra ölçülenler: Kafka'daki mesaj sayısı (bölüm ofsetlerinden), bronzdaki satır sayısı ve bronzdaki farklı
(bölüm, ofset) çifti (`is/akis_kontrol.py` K1). Üçü eşitse hiçbir mesaj kaybolmadı ve hiçbiri iki kez yazılmadı. ES belge sayısı
ile Kafka mesajı arasındaki fark (ör. 480.993 − 480.000 = 993) üreticinin %0,2 tekrarıdır.

## 12. Yapay zekâ kullanım beyanı

| Araç | Adım | Nasıl |
|---|---|---|
| Claude Code (Anthropic, Claude Opus 5.5) | kit analizi; Spark, Kafka ve ES kodu; deney ve grafik betikleri; README, rapor ve sunum metni | kodu ve metni yazdı, betikleri çalıştırdı, çıktıları okudu |

**Oran ve iş bölümü.** Kodun, deney betiklerinin, grafiklerin ve rapor metninin büyük
çoğunluğu Claude Code ile üretildi. Rapordaki sayılar Claude Code'un ana makinede çalıştırdığı betiklerin çıktılarıdır (`kanit/olcumler.csv` ve
`kanit/` günlükleri); geçersiz denemeler silinmedi.

Grubun payı:
- **Ortam:** Docker Desktop, başlangıç kiti ve geliştirme ortamı Bera'nın bilgisayarında kurulu ve hazırdı; ölçümler
  bu makinede yapıldı. Disk ve bellek sınırları, Docker'ın bakımı ve arızalarının giderilmesi grup tarafından yürütüldü.
- **Kitin incelenmesi:** başlangıç kiti (bileşenler, üretici, doğrulama betikleri) grup üyelerince de incelendi.
- **Araştırma ve kararlar:** şablon seçiminde ve mimari kararlarda karar mercii gruptu. Her kritik noktada (bileşen seçimi,
  watermark ve eşik değerleri, Delta ↔ Parquet, deney kapsamı, hangi projenin teslim edileceği) seçenekler ölçümleri ve
  riskleriyle birlikte incelendi, karşılaştırıldı ve karar grup tarafından verildi. Claude Code bu süreçte seçenekleri
  hazırlayan, ölçen ve uygulayan araç olarak kullanıldı.
- **Çalışma kuralları:** ölçülmemiş hiçbir sayının yazılmaması, geçersiz denemelerin silinmeden saklanması, gizli
  bilgilerin (IP tuzu) depoya girmemesi ve onaysız hiçbir şeyin yayımlanmaması kuralları gruptan geldi ve süreç boyunca
  denetlendi.
- **Gözden geçirme:** ara sonuçlar ve rapor taslağı grup tarafından okundu; eksikler ve hatalı ifadeler düzelttirildi.
- **Doğrulama:** Alaaddin sistemi kendi bilgisayarında ayrıca kurup çalıştırarak doğruladı.

Mimari kararların gerekçeleri raporda ölçümleriyle yazılıdır; sunumda bu gerekçeleri grup üyeleri savunur.

## 13. Katkı beyanı

| Üye | Yaptığı işler | Onay |
|---|---|---|
| Bera İbrahim İLKTÜRK | Şablon seçimi ve mimari kararlar (Alaaddin ile birlikte); başlangıç kitinin incelenmesi; seçeneklerin incelenip karşılaştırılması; Docker ve başlangıç kiti ortamının kendi bilgisayarında kurulumu, kaynak yönetimi ve arıza giderme; ölçümlerin bu makinede yürütülmesinin takibi; yapay zekâ ile çalışmanın yönlendirilmesi; ara sonuçların ve raporun gözden geçirilmesi; teslim dosyalarının ve deponun hazırlanması | imzalı (aşağıda) |
| Alaaddin AY | Şablon seçimi ve mimari kararlar (Bera ile birlikte); başlangıç kitinin incelenmesi; seçeneklerin incelenip karşılaştırılması; sistemin kendi bilgisayarında ayrıca kurulup çalıştırılması ve sonuçların doğrulanması; çalışma kurallarının (ölçümsüz sayı yok, gizli bilgi depoda yok) birlikte belirlenmesi ve denetlenmesi; ara sonuçların ve raporun gözden geçirilmesi; sunumun hazırlanması ve provası | imzalı (aşağıda) |

**İmzalar.** Yukarıdaki katkı beyanını okuduk ve onaylıyoruz. (11.12.2026)

![Bera İbrahim İLKTÜRK](imza/bera.png)

![Alaaddin AY](imza/alaaddin.png)

## Ekler

- **Ek A — Ortam:** `kanit/ortam.txt` (`dogrula` çıktısı; Kafka, S3, DuckDB, Spark → S3/Delta/Kafka ✅).
- **Ek B — Veri sözlüğü:** `rapor/veri-sozlugu.md`.
- **Ek C — Ölçümler:** `kanit/olcumler.csv` (zaman, ölçüm, değişken, tekrar, değer, birim, veri boyutu, makine).
- **Ek D — Planlar:** `kanit/explain-*.txt`.
