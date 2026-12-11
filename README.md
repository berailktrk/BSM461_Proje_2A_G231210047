# BSM 461 Dönem Projesi — Şablon 1: Web log analitiği

| | |
|---|---|
| Grup kodu | G231210047 · şube 2A |
| Üyeler | Bera İbrahim İLKTÜRK, Alaaddin AY |
| Şablon | 1 — Web log (`--sablon log`, konu `web-loglari`, anahtar `ip`) |
| Senaryo kartı | [`kanit/senaryo.txt`](kanit/senaryo.txt): e-ticaret sitesi, 6.000 istek/s, tepe 2×, uyarı ≤ 5 s, %1 geç ≤ 2 dk, kayıp ≤ %0,1, saklama 30 gün, servis p99 ≤ 2000 ms |
| Rapor / sunum | `rapor/` · `sunum/` |

Hat: **üretici → Kafka → Spark Structured Streaming → Delta (S3) + Elasticsearch → Kibana**; yan kol
**S3 ham JSON → Spark toplu ETL → Parquet + Delta → analiz**. Mimari: [`analiz/grafikler/mimari.png`](analiz/grafikler/mimari.png).

---

## 1. Sıfırdan çalıştırma

**Gerekenler:** Docker Desktop (Docker'a ≥ 7 GB bellek; ölçümler 24 CPU / 15,5 GB ile alındı), Git Bash
(`testler/*.sh` betikleri ana makinede Git Bash ile çalışır). Komutlar proje klasöründe, PowerShell'de.

> Git Bash'te `docker compose exec` içine `/kit/...` gibi mutlak yol yazarken başına `MSYS_NO_PATHCONV=1` ekleyin;
> yoksa Git Bash yolu Windows yoluna çevirir. Betikler bunu kendisi yapar.

### 1.1 Kit ve doğrulama
```powershell
docker compose up -d --build
docker compose exec araclar python araclar/dogrula.py
docker compose exec spark spark-submit is/dogrula_spark.py
docker compose exec araclar python araclar/senaryo.py --grup G231210047 --sablon log
```

### 1.2 Toplu hat (14 gün, 3 milyon olay)
```powershell
docker compose exec araclar python araclar/uretici.py --grup G231210047 --sablon log --toplu 3000000 --gun 14
docker compose exec spark spark-submit --driver-memory 3g is/toplu_log.py
docker compose exec spark spark-submit is/sorgular_log.py
docker compose exec spark spark-submit --driver-memory 3g testler/test_veri_kalitesi.py
```
Toplu verinin tarihleri üretim gününe göre kayar (kit: bitiş = bugün 00:00). Ölçümler 2026-12-06'da üretilen
veriyle alındı (2026-11-22 … 2026-12-05). Aynı grup kodu aynı içeriği üretir; sorgular tarih sabitine bağlı değildir.

### 1.3 Ölçümler (Z2, Z3, Z5, Z7) ve grafikler
```powershell
docker compose exec spark spark-submit is/bicim_log.py
docker compose exec spark spark-submit is/bolum_log.py
docker compose exec spark spark-submit is/perf_log.py
docker compose exec spark spark-submit is/delta_log.py
docker compose exec araclar python analiz/duckdb_log.py
docker compose exec araclar python analiz/esik_analizi.py
docker compose exec araclar python analiz/grafikler.py
docker compose exec araclar python analiz/mimari.py
docker compose exec spark bash testler/kesme_deneyi.sh
```
Spark UI: iş çalışırken http://localhost:4040, bittikten sonra History Server http://localhost:18080.

### 1.4 Akış hattı, Elasticsearch ve Kibana
```powershell
docker compose --profile arama --profile pano up -d
docker compose exec araclar python araclar/es_kur_log.py
docker compose exec araclar python araclar/kafka_konu.py kur --bolum 6 --sil
docker compose exec araclar python araclar/kibana_kur.py
```
İki terminalde (Git Bash'te `MSYS_NO_PATHCONV=1` ile):
```powershell
docker compose exec spark spark-submit --driver-memory 3g is/akis_log.py --etiket ana
docker compose exec araclar python araclar/uretici.py --grup G231210047 --sablon log --hiz 6000
```
Pano: http://localhost:5601/app/dashboards#/view/pano-web-log · ES sorguları: `docker compose exec araclar python analiz/es_sorgular.py`

### 1.5 Akış deneyleri (Git Bash, ana makineden)
```bash
bash testler/watermark_deneyi.sh          # 3 koşu: kart oranı, %30 geç (≤2 dk), %30 geç (≤6 dk)
bash testler/kirilma_deneyi.sh            # yeniden başlatma, Kafka kesintisi, S3 kesintisi, tepe yük
bash testler/patlama_olcumu.sh "<UTC başlangıç>"   # günlük 5xx patlamasında canlı uyarı gecikmesi
```

---

## 2. Dosyalar

| Klasör | İçerik |
|---|---|
| `is/` | Spark işleri. `toplu_log.py` (ETL), `sorgular_log.py` (T1, T2), `bicim_log.py` (Z2/Z4), `bolum_log.py` (Z3), `perf_log.py` (Z5 kararı), `delta_log.py` + `kesme_yaz.py` + `kesme_kontrol.py` (Z7), `akis_log.py` (Z8), `akis_kontrol.py` (kayıp/çift/watermark denetimi), `olcum.py` (ölçüm kaydı) |
| `analiz/` | `grafikler.py`, `mimari.py`, `esik_analizi.py`, `duckdb_log.py`, `akis_ozet.py`, `es_sorgular.py`; sonuç CSV'leri `analiz/veri/`, PNG'ler `analiz/grafikler/` |
| `araclar/` | Kitin araçları (üretici değiştirilmedi) + `es_kur_log.py`, `kafka_konu.py`, `kibana_kur.py` |
| `testler/` | `test_veri_kalitesi.py`, kesme/watermark/kırılma/patlama deneyleri, `akis_*.sh` yardımcıları |
| `kanit/` | `olcumler.csv` (bütün ölçümler), `explain-*.txt`, `spark-ui-*.png`, `kirilma-deneyi-*.txt`, akış günlükleri |
| `rapor/` | rapor ve veri sözlüğü |

---

## 3. Kitten farklar

| Değişiklik | Neden |
|---|---|
| `docker-compose.yml`: `name: bsm461-log`, `container_name` satırları kaldırıldı, imaj `bsm461-araclar-log:1` | Beş proje aynı makinede; her biri kendi birimleri, ağı ve konularıyla. Kitin sabit adları projeleri birbirine karıştırırdı (bir projenin `--toplu` üretimi diğerinin verisini silerdi). Portlar kitle aynı. |
| SeaweedFS: `-ip.bind=0.0.0.0`, sağlık denetiminde `127.0.0.1` | Windows/Docker Desktop'ta S3 portu yalnız 127.0.0.1'e bağlanıyor, `localhost` ise ::1'e çözülüyordu; kapsayıcı sağlıksız kalıyordu. |
| Spark kapsayıcısı History Server'ı başlatır (18080) | İş bitince de Spark UI ekran görüntüsü alınabilsin (Z5). |
| `araclar/uretici.py` | **Değiştirilmedi.** Seçenekleri komut satırından kullanıldı. |

**Kitin sadeleştirmeleri ↔ üretim karşılığı:** Kafka tek düğüm RF=1 ↔ 3 broker, RF=3, `min.insync.replicas=2`;
S3 tek düğüm ↔ çoğaltmalı / silme kodlu küme; Spark `local[*]` ↔ YARN/Kubernetes kümesi; ES tek düğüm, 0 kopya ↔
≥ 3 düğüm, ≥ 1 kopya; güvenlik kapalı ↔ TLS + SASL + IAM. Kit üreticisi Kafka kesintisinde
`BufferError: Local: Queue full` ile çöker (Z11); üretimde üretici kuyruk dolunca bekleyip yeniden denemeli.

---

## 4. Kararlar ve ölçümler (özet — ayrıntı ve gerekçeler raporda)

Bütün sayılar [`kanit/olcumler.csv`](kanit/olcumler.csv)'den. Makine: Docker 24 CPU / 15,5 GB (ana makine i7-13700HX, 31,7 GB, Windows 11).

| Bileşen | Sonuç |
|---|---|
| Z1 Ölçek | Olay başına 179,4 B (538,1 MB / 3 M JSON satırı) → 6.000/s × 86.400 = **93,0 GB/gün**, 30 gün **2,79 TB** ham. Parquet oranı %9,3 (50,2 / 538,1 MB) → 30 gün ≈ 260 GB. 10×: 27,9 TB ham, 100×: 279 TB → tek makineye sığmaz, dağıtık depolama + küme. |
| Z2 Biçim | JSON 538,1 MB ↔ Parquet snappy 50,2 MB. Aynı sorgu JSON 1,01 s ↔ Parquet 0,22 s (3 tekrar ortancası). zstd 42,1 MB, gzip 42,3 MB; okuma 0,16–0,24 s. |
| Z3 Bölümleme | `ip`: en büyük anahtar %24,5, ilk 10 IP %58,5, 8 bölümde en dolu/ort 3,37 → tuzlama K=8 ile 1,43. Bedel: groupBy 0,12 s → 0,24 s (küçük veride ikinci toplama aşaması pahalı). Kafka 6 bölüm, `ip` anahtarıyla en dolu/ort 2,63. |
| Z5 Toplu | broadcast join 0,65 s ↔ sort-merge 1,12 s; shuffle 200 bölüm 0,87 s / 8 → 0,76 s / 24 → 0,65 s (AQE kapalı), 200 + AQE 0,51 s. DuckDB aynı sorgular 0,08 s ve 0,10 s. |
| Z7 Delta | UPDATE: `yontem` boş 794 → 0, sürüm 0'da hâlâ 794. Kesme deneyi: Delta okunur kaldı (17.953.404 satır, eski sürüm), çıplak Parquet **okunamaz** (0 dosya, `UNABLE_TO_INFER_SCHEMA`). |
| Z8 Akış | Uyarı: 5 dk / 30 s kayan pencerede 5xx oranı > 0,18 (14 günün 14'ü yakalanır, 0 yanlış alarm; `analiz/esik_analizi.py`). Uyarı sorgusu tetikleme süresi p95 6,5 s, yani 5 s garanti değil. Canlı patlamada (2026-12-08 12:00Z, 9,0 M olay, kayıp 0) 28 pencerenin ilk uyarısı pencere sonundan p50 1,6 s, max 4,8 s sonra geldi. Akış başlangıç penceresinde 1 yanlış alarm oldu (rapor §8.5). ES sorgu p99: 22 / 6,7 / 77 ms. Watermark 3 dk: %1 ve %30 geç (≤ 2 dk) → kayıp 0; %30 geç ≤ 6 dk → 46.503 olay (%9,7) sayımdan düştü, bronz tabloda hepsi var. |
| Z10 Kalite | 3.000.000 = 1.691 karantina + 6.075 tekrar + 2.992.234 temiz. IP → tuzlu SHA-256 takma ad; işlenmiş tablolarda IPv4 deseni yok (`kanit/test-sonuclari.txt`). |
| Z11 Kırılma | Yeniden başlatma, Kafka kesintisi, S3 kesintisi, tepe yük (~9.200/s): dördünde de kayıp 0, çift yazım 0 (`kanit/kirilma-deneyi-akis.txt`). Kafka kesintisinde kitin üreticisi çöktü. Ayrıca 1 GB sürücüde OOM ve atomik yazma deneyi. |

---

## 5. Gizlilik

IP adresi kişisel veri sayılabilir (KVKK). Toplu hatta `ip` → tuzlu SHA-256'nın ilk 16 karakteri (`ip_takma`);
tuz `.gizli/ip_tuz` dosyasında, ilk çalıştırmada üretilir ve depoya girmez (`.gitignore`). Akış hattında ES'e
IP yerine yalnızca /24 ağ öneki (`ip_ag`, ör. `10.70.235.0/24`) yazılır; önek de bir kuruma/haneye
bağlanabileceği için kalan risk raporun 10. bölümünde   tartışılır.
