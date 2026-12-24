# Traffic Lights Sync - Güncel Teknik ve Araştırma Raporu

**Rapor tarihi:** 21 Aralık 2026
**Repo:** `Fe4ry/traffic_lights_sync`
**Dal:** `f`
**Güncel commit:** `d484b69`
**Son commit açıklaması:** `Merge pull request #3 from Fe4ry/main`
**Çalışma ağacı:** Temiz

## 1. Yönetici Özeti

Bu proje, SUMO tabanlı trafik simülasyonundan kavşak telemetrisini Kafka'ya taşıyan, PySpark Structured Streaming ile pencereleme ve trafik ışığı plan kararları üreten, sonuçları ClickHouse'a yazan ve komutları TraCI üzerinden SUMO'ya geri uygulayan bir adaptif trafik sinyalizasyon prototipidir.

Mevcut sistem:

- İki SUMO koridoru bulunuyor: Gebze Çayırova ve İzmit Çarşı/E-5.
- Gebze koridoru için üç trafik yoğunluk senaryosu ve üç seed ile kapsamlı ölçüm setleri üretilmiş.
- Stabil sabit plan karşılaştırmaları ve adaptif dinamik plan çalışmaları repository'de kayıtlı.
- Kafka, ClickHouse ve Spark altyapısı Docker Compose ile tanımlı.
- PySpark uygulaması ham telemetri, pencereleme metrikleri ve sinyal komutlarını uçtan uca işleyebilecek şekilde kodlanmış.
- TraCI köprüsü hem baseline hem dynamic çalışmayı, Kafka telemetrisi üretimini, komut tüketimini ve ClickHouse run özetini destekliyor.
- `PROJE_RAPORU.md` `.gitignore` içinde olduğu için yerelde güncel tutuluyor fakat varsayılan Git commit/diff kapsamına girmez.

## 2. Problemin Tanımı ve Amaç

Amaç, bir trafik koridorunda ana yol ve yan yol yoğunluklarını telemetri üzerinden izleyerek kavşak bazlı trafik ışığı planlarını dinamik biçimde değiştirmek ve sabit planlarla kıyaslamaktır.

Kullanılan temel metrikler:

- Kenardaki araç sayısı
- Kenardaki duran araç sayısı
- Kenardaki ortalama hız
- Kenardaki bekleme süresi
- Şerit sayısına göre normalize araç/duran araç yoğunluğu

Sinyal programları:

- `dengeli`: Ana ve yan yola dengeli yaklaşım
- `ana_cadde`: Ana yola daha uzun yeşil süre
- `yan_yol`: Yan yola daha uzun yeşil süre

## 3. Sistem Mimarisi

```text
SUMO / TraCI
    |
    | edge, şerit ve trafik ışığı telemetrisi
    v
sim_bridge.py
    |
    v
Kafka: traffic-raw-events
    |
    v
PySpark Structured Streaming
    |
    +--> Ham telemetri --> ClickHouse.raw_telemetry
    |
    +--> 15 sn pencere / 5 sn kaydırma
    |         |
    |         v
    |     windowed_metrics
    |         |
    |         v
    |     Karar motoru
    |         |
    |         v
    +--> traffic-signal-commands
              |
              v
          sim_bridge.py
              |
              v
          TraCI --> SUMO trafik ışığı planı

Docker Compose
  - Kafka
  - Spark Master
  - Spark Worker
  - Spark Streaming Application
  - ClickHouse
```

## 4. Teknolojiler

| Katman | Teknoloji |
|---|---|
| Simülasyon | SUMO, TraCI |
| Mesajlaşma | Apache Kafka 3.7.1, KRaft |
| Akış işleme | Apache PySpark 3.5.3 |
| Depolama | ClickHouse 24.8 |
| Orkestrasyon | Docker Compose |
| Dil | Python |
| Ağ/rota dosyaları | XML, OSM |

Python bağımlılıkları:

- `kafka-python-ng==2.2.3`
- `clickhouse-connect==0.8.6`
- `pyspark==3.5.3`

SUMO'nun Python paketlemesi `requirements.txt` içinde bulunmuyor; TraCI, sistemde kurulu ve `SUMO_HOME` tarafından erişilebilir olan SUMO üzerinden kullanılıyor.

## 5. Repository Dosya Haritası

### 5.1 Çekirdek kod

| Dosya | Rol |
|---|---|
| [`sim_bridge.py`](sim_bridge.py) | SUMO-TraCI ile Kafka köprüsü; telemetri üretir, komut dinler ve uygular |
| [`run_baseline.py`](run_baseline.py) | Gebze koridoru için tüm seed/senaryo kombinasyonlarında sabit plan çalıştırır |
| [`data-pipeline/streaming_job.py`](data-pipeline/streaming_job.py) | Kafka akışını okur, ham veriyi/pencere metriklerini ClickHouse'a yazar ve karar komutu üretir |
| [`data-pipeline/test_core.py`](data-pipeline/test_core.py) | Kafka producer/consumer ve ClickHouse `raw_telemetry` bağlantı testi |
| [`shared/params.json`](shared/params.json) | Aktif koridor, Kafka topic'leri, senaryolar, seed'ler ve karar eşikleri |
| [`clickhouse/init.sql`](clickhouse/init.sql) | Veritabanı tabloları ve migration benzeri ek kolonları |
| [`docker-compose.yml`](docker-compose.yml) | Kafka, ClickHouse, Spark master ve Spark worker servisleri |

### 5.2 SUMO ve veri dosyaları

| Dosya veya klasör | İçerik |
|---|---|
| [`sumo/gebze_cd/`](sumo/gebze_cd/) | Gebze Çayırova ağı, üç trafik yoğunluk senaryosu, TLS planları ve harita |
| [`sumo/izmit_carsi_e5/`](sumo/izmit_carsi_e5/) | İzmit Çarşı/E-5 için modüler kaynak ağ, derlenmiş ağ, rota ve üç yoğunluk senaryosu |
| [`sumo/gebze_cd/koridor.net.xml`](sumo/gebze_cd/koridor.net.xml) | Gebze ağı |
| [`sumo/gebze_cd/tls_plans.add.xml`](sumo/gebze_cd/tls_plans.add.xml) | Gebze için üç trafik ışığı program seti |
| [`sumo/izmit_carsi_e5/ag.net.xml`](sumo/izmit_carsi_e5/ag.net.xml) | İzmit derlenmiş ağı |
| [`sumo/izmit_carsi_e5/tls_plans.add.xml`](sumo/izmit_carsi_e5/tls_plans.add.xml) | İzmit trafik ışığı program seti |
| [`results/experiment_results.csv`](results/experiment_results.csv) | Yeni 18 çalışmalı sabit ve adaptif deney sonucu |
| [`results/baseline_results.csv`](results/baseline_results.csv) | Son baseline çalıştırmasının sonucu |

## 6. Konfigürasyon

`shared/params.json` içindeki aktif proje ayarları:

- Aktif koridor: `gebze_cd`
- Simülasyon süresi: 3600 saniye
- Warm-up: 300 saniye
- Seed'ler: `42`, `100`, `2026`
- Publish aralığı: her 1 simülasyon adımı
- Spark pencere: 15 saniye
- Spark kaydırma: 5 saniye
- Ardışık pencere: 2
- Minimum plan tutma süresi: 30 saniye
- Maksimum öncelik süresi: 300 saniye
- Araç/şerit eşiği: 5
- Duran araç/şerit eşiği: 3.5
- Ortalama bekleme eşiği: 25 saniye

Gebze koridorunda üç TLS vardır: `TLS_1`, `TLS_2`, `TLS_3`. İzmit koridorunda: `n_k1`, `n_isik`, `n_k2`, `n_k2_katilim`, `n_k3`, `n_k3_katilim`.

## 7. Veri Akışı ve Mesaj Şemaları

### 7.1 Telemetri

Ana Kafka topic'i: `traffic-raw-events`

Gerçek `sim_bridge.py` payload alanları:

- `corridor_id`
- `run_mode`
- `scenario`
- `event_id`
- `tls_id`
- `edge_id`
- `road_role`
- `lane_count`
- `current_program`
- `sim_time`
- `event_timestamp` (epoch milisaniye)
- `vehicle_count`
- `halting_vehicles`
- `avg_speed_ms`
- `avg_waiting_sec`

### 7.2 Sinyal komutu

Kafka topic'i: `traffic-signal-commands`

- `event_type`
- `corridor_id`
- `command_id`
- `tls_id`
- `target_program`
- `reason`
- `source_event_timestamp_ms`
- `command_timestamp_ms`

`sim_bridge.py` gelen komutları koridor, TLS ve program doğrulamasından geçirir. `seen_commands` set'i process içindeki tekrarlı komutları engeller.

## 8. PySpark Streaming Uygulaması

[`data-pipeline/streaming_job.py`](data-pipeline/streaming_job.py) üç temel akışı gerçekleştirir:

1. Ham Kafka mesajlarını ayrıştırır ve `raw_telemetry` tablosuna toplu olarak yazar.
2. `event_timestamp` veya geriye dönük uyumluluk için `event_timestamp_ms` kullanarak su işaretli 15 saniye pencereler oluşturur.
3. Araç/şerit, duran araç/şerit ve bekleme metriklerini gruplayarak kararı tetikler.

Karar motorunun mantığı:

- Ana yol/kıyı yoğunluğu için ağırlıklı şerit-normalize skorları hesaplar.
- Ardışık pencere ve minimum tutma süresini uygular.
- Ana cadde eşiğine göre `ana_cadde` planına geçer.
- Ana yol rahat, yan yol kritikse `yan_yol` planına geçer.
- Maksimum öncelik süresinden sonra dengeli programa dönme seçeneklerini kullanır.
- Senaryo başına tanımlı sabit öncelik planını doğrudan seçebilir.
- Seçilen komutu Kafka'ya gönderir ve `signal_commands` tablosuna kaydeder.

Checkpoint konumları Spark Docker çalışma alanında `/tmp/spark_raw_checkpoint_v2` ve `/tmp/spark_decision_checkpoint_v2` olarak tanımlıdır.

## 9. ClickHouse Veri Modeli

### `raw_telemetry`

Edge bazlı ham telemetri; corridor, run mode, TLS, edge, zaman damgası, araç ve bekleme metriklerini saklar.

### `windowed_metrics`

15 saniye pencere / 5 saniye kaydırma metrikleri:

- Ortalama araç/şerit
- Ortalama duran araç/şerit
- Ortalama bekleme
- Ortalama hız

### `signal_commands`

Üretilen plan değişikliği komutları:

- Önceki ve hedef program
- Karar nedeni
- Kaynak ve komut zaman damgası
- Karar gecikmesi milisaniye cinsinden

### `simulation_runs`

Simülasyon özeti:

- Run UUID
- Koridor ve senaryo
- Seed ve süre
- Üretilen telemetri sayısı
- Uygulanan komut sayısı
- Ortalama ve ağırlıklı bekleme
- Aktif plan
- Teleport sayısı
- Oluşturma zamanı

## 10. Docker Altyapısı

`docker-compose.yml`:

| Servis | Port veya rol |
|---|---|
| Kafka | Host `9094`, container `9092` |
| ClickHouse | HTTP `8123`, native `9000` |
| Spark Master | Web UI `8080`, cluster `7077` |
| Spark Worker | 2 CPU, 2 GB RAM |

Kalıcı volume'lar:

- `kafka_data`
- `clickhouse_data`

`data-pipeline` ve `shared` dizinleri Spark container'larına mount edilir.

## 11. Baseline ve Karşılaştırma Sonuçları

### 11.1 Yeni tam 3600 saniyelik deney seti

24 Aralık 2026 tarihinde 18 gerçek koşum tamamlandı: her senaryo için 3 seed ve sabit/adaptif iki kontrol yöntemi.

Sabit kontrol: `dengeli`

Ortak sürebilecek süre: 3600 saniye
Warm-up: 300 saniye
Seed: 42, 100, 2026

Önemli sonuçlar:

| Senaryo | Sabit bekleme | Adaptif bekleme | Bekleme değişimi | Adaptif seyahat süresi değişimi | Adaptif throughput değişimi |
|---|---:|---:|---:|---:|---:|
| Orta yoğunluk | 16.228 s | 16.228 s | %0.0 | %0.0 | %0.0 |
| Ana cadde yoğunluğu | 16.988 s | 20.006 s | %+17.765 | %+16.583 | %+0.115 |
| Yan yol yoğunluğu | 21.069 s | 20.752 s | %-1.505 | %-6.788 | %+5.4 |

Yan yol yoğunluğu senaryosunda adaptif kontrol beklemeyi yaklaşık %1.5, seyahat süresini yaklaşık %6.8 azaltmış ve throughput'u yaklaşık %5.4 artırmıştır. Ana cadde yoğunluğu senaryosunda adaptif kontrol bekleme, seyahat süresi, kuyruk ve duruşlarda kötüleşmiştir.

Detaylı ortalama, medyan, standart sapma ve %95 güven aralığı sonuçları:

- [`experiment_results.csv`](results/experiment_results.csv)
- [`experiment_summary.csv`](results/experiment_summary.csv)
- [`experiment_summary.json`](results/experiment_summary.json)
- [`experiment_manifest.json`](results/experiment_manifest.json)

Karşılaştırma dosyası 54 satırdır: 27 baseline ve 27 dynamic kayıt. Senaryolar üç seed ile çalıştırılmıştır: `42`, `100`, `2026`.

### 11.1 Baseline: ağırlıklı bekleme ortalamaları

| Senaryo | dengeli | ana_cadde | yan_yol |
|---|---:|---:|---:|
| Orta yoğunluk | 179.047 s | 151.935 s | 129.624 s |
| Ana cadde yoğunluğu | 18.832 s | 23.794 s | 13.856 s |
| Yan yol yoğunluğu | 45.469 s | 18.341 s | 63.779 s |

Bu özet, ölçümlerin seed ortalamaları üzerinden alınmıştır. Orta yoğunluk senaryosunda `yan_yol` en düşük ağırlıklı beklemeyi vermiştir. Ana cadde pik senaryosunda `yan_yol`; yan yol pik senaryosunda `ana_cadde` daha düşük ortalama vermiştir.

### 11.2 Dinamik karşılaştırma

| Strateji | Orta | Ana cadde pik | Yan yol pik |
|---|---:|---:|---:|
| adaptif_v2 ağırlıklı bekleme | 151.523 s | 19.283 s | 43.887 s |
| scenario_policy ağırlıklı bekleme | 144.767 s | 17.760 s | 47.437 s |
| fixed_scenario_policy ağırlıklı bekleme | 127.723 s | 14.673 s | 18.123 s |

`fixed_scenario_policy` bu sonuç setinde:

- Orta yoğunlukta adaptif varyantlara göre daha düşük bekleme üretmiş
- Ana cadde pik senaryosunda en düşük beklemeyi vermiş
- Yan yol pik senaryosunda en belirgin iyileşmeyi sağlamış

Ancak bu bulgular yalnızca 3 seed ve tek koridorla sınırlandırılmıştır. İstatistiksel güvenilirlik için daha fazla seed, tekrar ve telemetri doğrulaması gerekir.

### 11.3 Dinamik komut sayıları

- `adaptif_v2`: Orta 3, ana cadde pik ortalama 6.3, yan yol pik ortalama 9.7 komut
- `scenario_policy`: Orta 3, ana cadde pik ortalama 3.7, yan yol pik ortalama 9.7 komut
- `fixed_scenario_policy`: Her senaryoda seed başına ortalama 3 komut

## 12. Simülasyon Kapsamı

### Gebze

- Gerçek/kurallı toplam 190 edge
- 67 junction
- 3 trafik ışığı
- 3 senaryo
- 3 seed
- 3600 saniye simülasyon
- 300 saniye warm-up

Gebze senaryoları:

- `senaryo_orta`
- `senaryo_ana_cadde_yogunluk_artisi`
- `senaryo_yanyol_yogunluk`

### İzmit

- Modüler `nodes/edges/connections` kaynakları
- Derlenmiş `ag.net.xml`
- 6 trafik ışığı
- Üç ayrı route yoğunluğu: düşük, orta, yoğun
- 11 rotayı içeren temel route dosyası

İzmit için henüz 54 satırlık karşılaştırma dosyasına giren baseline/dynamic ölçüm setleri üretilmemiştir.

## 13. Uygulama Durumu

| Bileşen | Durum |
|---|---|
| SUMO ağları | Hazır |
| TraCI köprüsü | Hazır |
| Kafka telemetri üretimi | Hazır |
| Kafka komut tüketimi | Hazır |
| PySpark ham telemetri akışı | Hazır |
| PySpark pencereleme | Hazır |
| Karar motoru | Hazır/prototip |
| ClickHouse telemetri tablosu | Hazır |
| ClickHouse pencere tablosu | Hazır |
| ClickHouse komut tablosu | Hazır |
| Simulation run özeti sink'i | `sim_bridge.py` içinde hazır |
| Docker servis tanımı | Hazır |
| Baseline karşılaştırma | Gebze için hazır |
| İzmit baseline | Henüz hazırlanmadı |

## 14. Doğrulama

Güncel doğrulama çalışmaları:

- Python dosyaları `compileall` ile derlenebilir durumda.
- 14 XML dosyası XML ayrıştırma ve SUMO yapılandırma doğrulamasında hatasız açıldı.
- Gebze ve İzmit SUMO yapılandırmaları `--end 1` ile çalıştırıldı.
- `docker compose config --quiet` başarılı.
- Git çalışma ağacı temiz.
- Repository 38 takip edilen kaynak dosyası ve yaklaşık 1.813 KB içerik üzerinden incelendi.
- `git diff --check` temiz.

Not: Docker container'ları veya Kafka/ClickHouse/Spark uçtan uca akışı bu rapor süresinde yeniden ayağa kaldırılmadı; çalışma doğrulaması repository kodu ve yapılandırma düzeyindeydi.

## 15. Bilinen Eksikler ve Riskler

### 15.1 Kullanım ve dokümantasyon

- [`README.md`](README.md) yalnızca proje adını içermektedir.
- Kurulum, SUMO sürümü, Docker başlatma, Spark submit, test ve kapatma talimatları eksiktir.
- `.env` ve yerel VS Code ayarları ignore edilmiş durumda fakat örnek `.env.example` yoktur.

### 15.2 Veri ve çalışma kimliği

- `event_id` tekliği TLS, edge ve simülasyon saniyesine bağlıdır; iki ayrı çalışma aynı simülasyon saniyesinde aynı event ID'yi üretebilir.
- `run_id` ve run event/telemetri korelasyonu baseline sonuçlarından daha güçlü standartlaştırılmalıdır.
- Kafka tüketicileri process içindeki `seen_commands` set'iyle idempotency uygular; set process yeniden başladığında sıfırlanır.
- Memory içindeki Spark `TLS_STATE` sadece process ömründe tutulur.

### 15.3 Altyapı

- Docker Compose'ta servis healthcheck'leri ve startup dependency readiness yoktur.
- Kafka, ClickHouse ve Spark paket bağımlılıkları üretim hataları için yeterince sertleştirilmemiştir.
- Spark image'ındaki gerçek Kafka/ClickHouse ek paketleri compose üzerinde açıkça yönetilmiyor.
- ClickHouse şifresi ve diğer yerel yapılandırmalar repository'deki compose dosyasında düz metin olarak bulunuyor.
- Docker/Kafka/ClickHouse restart politikasında veya production secret yönetiminde sınırlama vardır.

### 15.4 Ölçüm metodolojisi

- Karşılaştırmalar sadece 3 seed ile yapılmıştır.
- Dinamik ve baseline CSV'ler farklı formatlarda; dynamic dosyalarında bazı hız/duran sütunları boş olabilir.
- Baseline ve dinamik ölçüm metriklerinin hesaplama şekli tutarlılığı sorgulanmalı ve ortak bir deney protokolüne bağlanmalı.
- İzmit koridoru henüz ölçüm karşılaştırma setinde değildir.

## 16. Önerilen Geliştirme Planı

1. `README.md` dosyasını Windows kurulumu, SUMO kurulumu, Docker, Spark ve örnek komutlarla doldur.
2. Spark paket bağımlılıklarını compose veya requirements/packaged JAR seviyesinde netleştir.
3. Docker servislerine healthcheck, Kafka topic bekleme ve retry/backoff ekle.
4. Run ID'yi tüm telemetri, pencere, komut ve run özetlerine taşı.
5. `command_id` ve run ID bazlı ClickHouse idempotency/tekrar kontrolü ekle.
6. `test_core.py` dosyasını gerçek pytest fixture'larına ve test container'larına dönüştür.
7. Kafka, PySpark ve ClickHouse için smoke/e2e test komutları ekle.
8. İzmit koridoruna seed/senaryo baseline çalıştırma desteği ekle.
9. Seed sayısını artır, ortalama, medyan ve güven aralığı raporla.
10. Ortak telemetri şemasını tek `event_timestamp_ms` veya `event_timestamp` alanında standardize et.
11. `.env.example` ekle ve secrets yönetimini belgele.
12. Spark state'i process dışında kalıcı hale getirip restart sonrası kararı stabilize et.

## 17. Çalıştırma Komutları

```powershell
# Altyapıyı başlat
docker compose up -d

# Gebze baseline çalıştırma
python run_baseline.py

# Belirli bir sabit plan için baseline
python run_baseline.py --plan dengeli
python run_baseline.py --plan ana_cadde
python run_baseline.py --plan yan_yol

# Dinamik köprü; Kafka açık
python sim_bridge.py --corridor gebze_cd --scenario senaryo_orta.rou.xml --seed 42 --mode dynamic

# Dinamik köprü; yerel Kafka olmadan
python sim_bridge.py --corridor gebze_cd --scenario senaryo_orta.rou.xml --seed 42 --mode baseline --no-kafka

# SUMO GUI ile çalıştır
python sim_bridge.py --corridor gebze_cd --scenario senaryo_orta.rou.xml --seed 42 --mode dynamic --gui

# Kafka/ClickHouse test akışı
python data-pipeline/test_core.py

# Docker yapılandırmasını doğrula
docker compose config --quiet

# Gebze ve İzmit yapılandırmasını kısa çalıştır
sumo -c sumo/gebze_cd/koridor.sumocfg --end 1 --no-step-log true
sumo -c sumo/izmit_carsi_e5/sumo.sumocfg --end 1 --no-step-log true

# Python sözdizimi doğrulama
python -m compileall -q run_baseline.py sim_bridge.py data-pipeline sumo/gebze_cd/plan_uret.py
```

## 18. Raporun Çıkarım Notları

- Proje artık yalnızca mimari taslak değil, çalışan TraCI-Kafka köprüsü, PySpark streaming karar motoru, ClickHouse şeması ve deney sonuçları içeren prototip aşamasındadır.
- Sinyal değişiklikleri ve pencereleme kodlanmıştır; ancak üretim seviyesinde test, deployment, restart dayanıklılığı ve istatistiksel deney protokolü henüz tamamlanmamıştır.
- En yüksek sonraki öncelikler: gerçek e2e doğrulama, README, run/idempotency standardizasyonu, Spark çalışma sağlamlığı ve İzmit koridorunun da karşılaştırmaya dahil edilmesidir.
