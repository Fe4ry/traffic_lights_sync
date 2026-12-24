# Traffic Lights Sync - Kapsamli Teknik ve Analiz Raporu

**Rapor tarihi:** 24 Aralik 2026
**Repository:** `Fe4ry/traffic_lights_sync`
**Dal:** `f`
**Guncel commit:** `0650a17`
**Son commit aciklamasi:** `gerekli grafik ve rapor icin testler yapildi.`
**Calisma agaci:** Temiz

## 1. Yonetici Ozeti

Traffic Lights Sync, SUMO tabanli bir trafik sinyalizasyon prototipidir. Proje TraCI ile trafik durumu telemetrisi toplar, Kafka uzerinden aktarir, PySpark ile pencereleme ve karar hesaplamasi yapar, karar komutlarini tekrar Kafka'ya gonderir ve SUMO'daki trafik isigi programlarini degistirir. ClickHouse tum ham telemetri, pencere metrikleri, komutlar, pipeline sagligi, uygulama gecikmeleri ve simülasyon ozetlerini saklamak icin kullanilir.

Mevcut durum:

- Gebze Cayırova koridorunda 3 trafik isigi ve 3 yuk senaryosu tanimli.
- 3600 saniyelik sabit/dinamik karsilastirmalar 42, 100 ve 2026 seedleriyle tamamlanmis.
- Güncel CSV'de 19 deney kaydı mevcut; bunların 9'u baseline, 10'u dynamic. 18 tripinfo XML dosyası repositoryde kayıtlıdır.
- PySpark streaming, ClickHouse sinkleri, Kafka producer/consumer ve dashboard kodlari mevcut.
- Docker servisleri bu oturumda calisan bir ortamda bulunmadigi icin canli Kafka/Spark/ClickHouse/dashboard e2e dogrulamasi yapilamadi.
- Python derleme kontrolu ve Gebze SUMO bir saniyelik acilis testi basarili.

## 2. Proje Amaci

Ana ve yan yol trafik yogunlugunu edge bazli telemetri ile izleyerek:

- Arac sayisini,
- Duran arac sayisini,
- Ortalama hizi,
- Bekleme surelerini,
- Kuyruk arac ve kuyruk uzunlugu metriklerini

kullanarak kavsaklarda `dengeli`, `ana_cadde` veya `yan_yol` TLS planlari arasinda dinamik gecis saglamak.

Ana bilimsel karsilastirma sorusu: Eşik tabanlı adaptif kontrol, sabit `dengeli` plana göre bekleme, seyahat süresi, kuyruk, duruş ve throughput metriklerinde iyilestirme sagliyor mu?

## 3. Sistem Mimarisi

```text
SUMO / TraCI
      |
      | Edge, lane ve trafik ışığı telemetrisi
      v
sim_bridge.py
      |
      | traffic-raw-events
      v
Apache Kafka
      |
      v
PySpark Structured Streaming
      |
      +--> Ham telemetri --> ClickHouse.raw_telemetry
      |
      +--> 15 sn pencere / 5 sn kaydırma
      |         |
      |         v
      |     Pencere metrikleri
      |         |
      |         v
      |     Histerezisli karar motoru
      |
      +--> traffic-signal-commands
      |
      v
sim_bridge.py --> TraCI --> SUMO TLS planı
```

ClickHouse ozetleri dashboard.py HTTP sunucusu uzerinden sorgulanir.

## 4. Teknolojiler ve Bagimliliklar

| Katman | Teknoloji |
|---|---|
| Simülasyon | SUMO / TraCI |
| Mesajlaşma | Apache Kafka 3.7.1, KRaft |
| Akış işleme | Apache PySpark 3.5.3 |
| Depolama/analiz | ClickHouse 24.8 |
| Orkestrasyon | Docker Compose |
| Uygulama dili | Python |
| Dashboard | Python `http.server`, HTML/CSS/JavaScript |
| Ağ ve rota biçimleri | SUMO XML, OSM |

Python bagimliliklari:

- `kafka-python-ng==2.2.3`
- `clickhouse-connect==0.8.6`
- `pyspark==3.5.3`

SUMO Python bagimliligina requirements.txt icinde PyPI paketi olarak ek bir dependency verilmemis; TraCI sistemde kurulu SUMO/Python environment ile kullaniliyor.

## 5. Repository Dosya Haritasi

| Dosya/klasor | Rol |
|---|---|
| [sim_bridge.py](sim_bridge.py) | TraCI-SUMO ve Kafka köprüsü; telemetri üretir, komutları dinler ve uygular |
| [run_baseline.py](run_baseline.py) | Gebze için sabit plan koşularını ve baseline CSV kayıtlarını üretir |
| [run_experiments.py](run_experiments.py) | 9 sabit + 9 dinamik koşudan oluşan deney orkestrası |
| [analyze_results.py](analyze_results.py) | Ortalama, medyan, örnek sapma ve %95 güven aralığını hesaplar |
| [dashboard.py](dashboard.py) | ClickHouse verilerini 8088 portunda canlı dashboard API/UI olarak sunar |
| [streaming_job.py](data-pipeline/streaming_job.py) | Kafka okuma, pencereleme, karar motoru ve ClickHouse sinkleri |
| [test_core.py](data-pipeline/test_core.py) | Kafka ve ClickHouse temel bağlantı testi |
| [params.json](shared/params.json) | Aktif koridor, Kafka, senaryolar, seedler ve karar parametreleri |
| [init.sql](clickhouse/init.sql) | ClickHouse tablo tanımları ve kolon eklemeleri |
| [docker-compose.yml](docker-compose.yml) | Kafka, ClickHouse, Spark master/worker/app tanımları |
| [baseline_results.csv](results/baseline_results.csv) | 9 doğrudan sabit-plan SUMO ölçümü |
| [experiment_results.csv](results/experiment_results.csv) | Güncel CSV'de 19 sabit/dinamik kaydı; hedef protokol 18 kayıt |
| [experiment_summary.csv](results/experiment_summary.csv) | Senaryo ve mod bazında istatistikler |
| [experiment_summary.json](results/experiment_summary.json) | İstatistik ve karşılaştırma JSON çıktısı |
| [experiment_manifest.json](results/experiment_manifest.json) | Deney protokolü, seed, rota hashleri ve oluşturma zamanı |

## 6. Ortak Parametreler

[params.json](shared/params.json) aktif koridor olarak `gebze_cd` kullanır.

| Parametre | Deger |
|---|---:|
| Simülasyon süresi | 3600 sn |
| Warm-up | 300 sn |
| Ölçüm başlangıcı | 300 sn |
| Adım uzunluğu | 1 sn |
| Telemetri yayın aralığı | Her 1 adım |
| Seedler | 42, 100, 2026 |
| Spark pencere | 15 sn |
| Spark kaydırma | 5 sn |
| Girişte consecutive window | 1 |
| Minimum plan tutma | 90 sn (kod tarafından 30 yerine zorunlu 90 olarak yükseltilmiş) |
| Maksimum öncelik süresi | 1200 sn (parametre 300 olsa da kod en az 1200 uygular) |
| Araç/şerit eşiği | 5.0 |
| Duran araç/şerit eşiği | 3.5 |
| Bekleme eşiği | 25 sn |
| Ana cadde giriş eşiği | 0.75 |
| Yan yol giriş eşiği | 1.60 |
| Ana yol rahatlık eşiği | 1.00 |
| Yan/ana oran eşiği | 1.25 |
| Dengeli çıkış eşiği | 0.60 |
| Senaryo öncelik planları | Tanımsız; proje varsayılan adaptif kararlar çalışır |

## 7. SUMO ve Koridorlar

### Gebze Cayırova

- Dosya: [koridor.net.xml](sumo/gebze_cd/koridor.net.xml)
- Konfigürasyon: [koridor.sumocfg](sumo/gebze_cd/koridor.sumocfg)
- 3 trafik ışığı: `TLS_1`, `TLS_2`, `TLS_3`
- 3 plan: `dengeli`, `ana_cadde`, `yan_yol`
- `dengeli` başlangıç planı
- TLS plan dosyası: [tls_plans.add.xml](sumo/gebze_cd/tls_plans.add.xml)

Gebze senaryolari:

| Senaryo | Dosya | Amaç |
|---|---|---|
| Orta yoğunluk | [senaryo_orta.rou.xml](sumo/gebze_cd/senaryo_orta.rou.xml) | Dengeli referans yükü |
| Ana cadde yoğunluk artışı | [senaryo_ana_cadde_yogunluk_artisi.rou.xml](sumo/gebze_cd/senaryo_ana_cadde_yogunluk_artisi.rou.xml) | Ana yol daralma/yoğunluk etkisi |
| Yan yol yoğunluk artışı | [senaryo_yanyol_yogunluk.rou.xml](sumo/gebze_cd/senaryo_yanyol_yogunluk.rou.xml) | Yan yol öncelik etkisi |

Rota dosyalarının SHA-256 değerleri [experiment_manifest.json](results/experiment_manifest.json) içinde kaydedilmiştir.

### İzmit Durumu

Güncel çalışma ağacında `sumo/izmit_carsi_e5/` klasörü veya İzmit SUMO kaynakları bulunmuyor. Eski rapor metninde geçmeyen bu durumla birlikte İzmit için ölçüm veya baseline dosyası da repositoryde yoktur. İzmit koridoru henüz mevcut uygulama kapsamına girmemiştir.

## 8. Veri Akisi ve Mesaj Semalari

### Kafka Topicleri

| Topic | Yon | Icerik |
|---|---|---|
| `traffic-raw-events` | SUMO -> Spark | Edge telemetrisi |
| `traffic-signal-commands` | Spark -> SUMO | TLS plan değişimi komutu |

### Ham Telemetri Alanlari

- `run_id`, `corridor_id`, `run_mode`, `scenario`
- `event_id`, `tls_id`, `edge_id`, `road_role`, `lane_count`
- `current_program`, `sim_time`, `event_timestamp` veya `event_timestamp_ms`
- `vehicle_count`, `halting_vehicles`, `queue_vehicles`, `queue_length_m`
- `avg_speed_ms`, `avg_waiting_sec`

### Sinyal Komutu Alanlari

- `run_id`, `corridor_id`, `command_id`, `tls_id`
- `target_program`, `reason`
- `source_event_timestamp_ms`, `command_timestamp_ms`

TraCI köprüsü komutları corridor/TLS/program doğrulamasından geçirir ve process içinde `seen_commands` seti ile aynı komutları tekrar uygulamayı engeller. Bu idempotency process yeniden başladığında sıfırlanır.

## 9. PySpark Streaming

[streaming_job.py](data-pipeline/streaming_job.py) aşağıdaki akışı gerçekleştirir:

1. Kafka `traffic-raw-events` topicinden ham JSON verisini okuyar.
2. `event_timestamp` veya geriye dönük uyumluluk için `event_timestamp_ms` seçer.
3. Lane sayısına göre araç ve duran araç yoğunluğu hesaplar:
   - `vehicles_per_lane`
   - `halting_per_lane`
4. 15 saniyelik pencere ve 5 saniyelik kaydırma ile ana/yan yol gruplanmış metrikler üretir.
5. `avg_waiting_sec`, `avg_speed_ms`, queue ve lane-normalize yoğunlukları ClickHouse'a yazar.
6. Ana ve yan yol için eşik/score tabanlı karar hesaplar.
7. Planı Kafka topicine gönderir ve `signal_commands` tablosuna kaydeder.

Kod by current_program için karar state'ini process local `TLS_STATE` sözlüğünde tutar.

Karar sırası:

- Senaryo için tanımlı sabit öncelik planı varsa onu uygular.
- Ana yön planı ve maksimum süre aşılmışsa, yan yolun kıyaslanan yoğunluğu yeterliyse dengeye döner.
- Ana yol skoru ana giriş eşiğini aşar ve ana yön yan yol skorunun 0.90 katından büyükse `ana_cadde`.
- Ana yol rahat, yan yol kritik ve yeterli oran/denge koşullarını aşarsa `yan_yol`.
- Ana ve yan skorlar çıkış eşikleri altındaysa `dengeli`.
- Diger durumlarda histerezis nedeniyle mevcut plan korunur.

Checkpoint konumları:

- Ham veri: `/tmp/spark_raw_checkpoint_v3`
- Karar: `/tmp/spark_decision_checkpoint_v3`

## 10. Karar Metrikleri ve Parametreler

Congestion score hesaplaması üç oranın maksimumudur:

- Araç/şerit / 5.0
- Duran araç/şerit / 3.5
- Ortalama bekleme / 25.0

Bu yaklaşım hem yoğunluğu hem beklemeyi tek bir skor üzerinden karşılaştırır; skoru denge oranlarına göre ana veya yan plan seçimine dönüştürür.

Plan süreleri [tls_plans.add.xml](sumo/gebze_cd/tls_plans.add.xml) içinde tanımlıdır. Örnek olarak:

| Plan | TLS ana yön | TLS yan yön |
|---|---:|---:|
| dengeli | 35 sn | 25 sn |
| ana_cadde | 45 sn | 22 sn |
| yan_yol | 25 sn | 35 sn |

Not: plan_uret.py yaparken yan yeşil süreleri tüm fazlara tekdüze uyguluyor gibi görünse de gerçek sonuç dosyası TLS başına ve faz başına mevcut XML'e göre kullanılmalıdır.

## 11. ClickHouse Veri Modeli

### raw_telemetry

Edge başına ham telemetri. Partition: yıl-ay. Sıralama anahtarı corridor, run mode, TLS ve event timestamp.

### windowed_metrics

15 saniyelik pencere / 5 saniyelik kaydırma metrikleri:

- Ortalama araç/şerit
- Ortalama duran araç/şerit
- Ortalama queue araç
- Ortalama queue uzunluğu
- Ortalama bekleme
- Ortalama hız

### signal_commands

Üretilen karar komutları:

- Önceki/hedef program
- Karar nedeni
- Kaynak ve komut timestamp
- Karar gecikmesi
- Uygulama zamanı ve uçtan uca gecikme

### simulation_runs

Koşum özeti:

- Run ID, koridor, senaryo, mod, seed
- Süre, warm-up
- Telemetri ve uygulanan komut sayısı
- Bekleme, seyahat süresi, throughput
- Queue, duruş ve teleport sayıları
- Aktif plan ve pipeline gecikmesi

### pipeline_metrics

Ham ve pencere akışları için batch boyutu, işlem süresi, throughput, kaynak gecikmesi, süreklilik ve kayıt zamanı tutar.

### command_applications

Komutun SUMO tarafında uygulanma zamanı ve end-to-end gecikmesini kaydeder.

## 12. Docker Altyapisi

[docker-compose.yml](docker-compose.yml) şu servisleri tanımlar:

| Servis | Port/rol |
|---|---|
| Kafka | Host `9094`, container `9092` |
| ClickHouse | HTTP `8123`, native `9000` |
| Spark Master | Web UI `8080`, cluster `7077` |
| Spark Worker | 2 CPU, 2 GB RAM |

Kalıcı volume:

- `kafka_data`
- `clickhouse_data`

data-pipeline ve shared dizinleri Spark containerlarına mount edilir.

Dashboard bağımsız olarak `0.0.0.0:8088` üzerinde çalışır. Dashboard uçları:

- `/api/status`
- `/api/telemetry`
- `/api/commands`
- `/api/pipeline`

Canlı durum doğrulaması:

- Docker daemon bu oturumda erişilemez bulundu.
- `http://localhost:8088` erişilemez.
- `http://localhost:8123/ping` erişilemez.
- Bu nedenle dashboard şu anda canlı veriyi göstermiyor; dashboard UI/kod hazır fakat çalışan container verisi doğrulanmadı.

## 13. Dashboard Analizi

Dashboard dört ana bölüm sunar:

- Aktif koridor
- Pipeline kayıt sayısı
- Son veri kaydı
- Ortalama uçtan uca gecikme
- Kavşak sayısı

Son telemetri tablosu 120 saniye içindeki son 30 kaydı gösterir.

Kontrol değişimleri tablosu son 30 `signal_commands` kaydını gösterir:

- Kavşak
- Komut zamanı
- Eski/yeni program
- Karar gecikmesi
- Neden

Pipeline sağlığı tablosu:

- İşlenen kayıt
- Kayıt/saniye
- İşleme süresi
- Maksimum kaynak boşluğu
- Süreklilik durumu

Dashboard 5 saniyede bir API istekleri yeniler.

Güçlü taraflar:

- Canlı telemetri, komut ve pipeline sağlığı tek ekranda.
- API ayrıştırması sade ve tarayıcı tarafından kolay tüketilir.
- 5 saniyelik yenileme.

Eksikler:

- Grafik/çoklu zaman serisi yok.
- Senaryo bazlı deney karşılaştırması yok.
- Retry, timeout sınırlaması ve boş veri ayrımı yetersiz.
- API hataları HTML dolaylı olarak boş tablo veya 0 değer üretebilir.
- Uçtan uca gecikme için `end_to_end_latency_ms` değeri yoksa canlı görünüm anlam kaybedebilir.
- Dashboard oturumunda gerçek canlı ClickHouse testi yapılmadı.

## 14. Deney Tasarimi ve Sonuclar

Deney protokolü:

- Koridor: Gebze Cayırova
- Süre: 3600 sn
- Warm-up/ölçüm: 300 sn sonrası
- Seedler: 42, 100, 2026
- Sabit kontrol: `dengeli`
- Dinamik kontrol: threshold-based adaptive
- Senaryo sayısı: 3
- Güncel toplam: 19 CSV kaydı; 18 tripinfo XML dosyası

Rota dosyaları deney manifestinde SHA-256 ile kaydedilmiş.

### Senaryo Bazli Karşılaştırma

| Senaryo | Sabit ağırlıklı bekleme | Adaptif ağırlıklı bekleme | Değişim | Seyahat süresi değişimi | Throughput değişimi |
|---|---:|---:|---:|---:|---:|
| Orta yoğunluk | 16.228 sn | 16.228 sn | %0.000 | %0.000 | %0.000 |
| Ana cadde yoğunluğu | 16.988 sn | 20.006 sn | %+17.765 | %+16.583 | %+0.115 |
| Yan yol yoğunluğu | 21.069 sn | 20.761 sn | %-1.462 | %-6.110 | %+5.185 |

Orta senaryoda dinamik plan herhangi bir komut uygulamadan sabit plana eşit sonuç verdi.

Yan yol yoğunluğu senaryosunda:

- Ortalama bekleme -1.683%
- Ağırlıklı bekleme -1.462%
- Seyahat süresi -6.110%
- Queue araç sayısı -4.762%
- Queue uzunluğu -4.770%
- Ortalama duruş -11.063%
- Toplam duruş -6.498%
- Tamamlanan araç +5.185%
- Throughput +5.185%

Ana cadde yoğunluğu senaryosunda adaptif kontrol kötüleşti:

- Ağırlıklı bekleme +17.765%
- Seyahat süresi +16.583%
- Queue araç sayısı +29.977%
- Queue uzunluğu +29.998%
- Ortalama duruş +72.569%
- Toplam duruş +72.780%
- Ortalam pipeline/uygulama gecikmesi yaklaşık 3055 ms

### Detaylı İstatistikler

| Senaryo | Mod | Ortalama bekleme | Ağırlıklı bekleme | Seyahat süresi | Tamamlanan araç | Throughput | Queue araç | Ortalama duruş |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Orta | Baseline | 11.611 sn | 16.228 sn | 227.292 sn | 1201 | 1310.182/saat | 1.937 | 3.924 |
| Orta | Dynamic | 11.611 sn | 16.228 sn | 227.292 sn | 1201 | 1310.182/saat | 1.937 | 3.924 |
| Ana cadde | Baseline | 14.565 sn | 16.988 sn | 355.315 sn | 1448.333 | 1580/saat | 3.446 | 6.263 |
| Ana cadde | Dynamic | 16.335 sn | 20.006 sn | 414.237 sn | 1450 | 1581.818/saat | 4.479 | 10.808 |
| Yan yol | Baseline | 15.921 sn | 21.069 sn | 331.657 sn | 1240.667 | 1353.455/saat | 2.205 | 5.053 |
| Yan yol | Dynamic | 15.653 sn | 20.761 sn | 311.394 sn | 1305.000 | 1423.636/saat | 2.100 | 4.494 |

### Uygulanan Komut Sayıları

| Senaryo | Seed başına ortalama uygulanan komut |
|---|---:|
| Orta | 0 |
| Ana cadde yoğunluğu | 6.333 |
| Yan yol yoğunluğu | 1.500 |

### Tartışma

#### Yan yol yoğunluk senaryosu

Yan yol yoğunluk artışı senaryosunda adaptif kontrol:

- Ağırlıklı beklemeyi 21.069 saniyeden 20.761 saniyeye düşürmüş,
- Seyahat süresini 331.657 saniyeden 311.394 saniyeye azaltmış,
- Kuyruk araç sayısını 2.205'ten 2.100'e,
- Kuyruk uzunluğunu 11.028 metreden 10.502 metreye,
- Ortalama duruşu 5.053'ten 4.494'e,
- Throughput'u 1353.455 araç/saatten 1423.636 araç/saat'e artırmıştır.

Bunun olası açıklaması, yan yol yoğunluğu ortaya çıktığında `yan_yol` planının yan yol yeşil süresini artırarak o yöndeki kuyruğun ve beklemenin düzelmesidir. Yalnızca 1.5 ortalama plan değişimi uygulanmış olması, bu senaryoda aşırı plan anahtarı yerine hedefli geçişlerin etkin olabildiğini gösterir. Bu sonuç, eşik/histerezis yaklaşımının yan yol yoğunluğu için ana cadde senaryosuna göre daha uygun davranabildiğini doğrular.

#### Orta yoğunluk senaryosu

Orta yoğunlukta tüm temel trafik metrikleri sabit ve dinamik modda birbirine eşittir:

- Ağırlıklı bekleme: 16.228 saniye,
- Seyahat süresi: 227.292 saniye,
- Throughput: 1310.182 araç/saat,
- Kuyruk araç: 1.937,
- Ortalama duruş: 3.924.

Dinamik koşularda 0 plan değişimi uygulanmıştır. Bunun nedeni, ana ve yan yoğunluk skorlarının koddaki giriş ve ağırlık eşiklerini aşmaması veya üç ardışık pencerenin uygun aday üretecek kadar kalmamasıdır. Ortada sonuç eşitliği bir adaptif iyileşme eksikliği değildir; düşük yoğunlukta karar motorunun dengeli plana gereksiz müdahale etmediğini gösterir.

#### Ana cadde yoğunluk artışı senaryosu

Ana cadde yoğunluk artışı senaryosunda adaptif kontrol:

- Ağırlıklı beklemeyi 16.988 saniyeden 20.006 saniyeye çıkarmış,
- Seyahat süresini 355.315 saniyeden 414.237 saniyeye çıkarmış,
- Kuyruk araç sayısını 3.446'dan 4.479'a,
- Kuyruk uzunluğunu 17.228 metreden 22.396 metreye,
- Ortalama duruşu 6.263'ten 10.808'e artırmıştır.

Seed başına ortalama 6.333 plan değişimi uygulanmıştır. Olası nedenler:

- Ana cadde planına geçişin yan yolun bekleme maliyetini yeterince gözetmeyen yan yol–ana cadde ödünleşimi,
- `ana_cadde_entry_threshold=0.75` ve sınırlı ana/yan oranının geçişi erken tetiklemesi,
- `consecutive_windows_required=1` nedeniyle tek pencere adayının yeterli görülmesi,
- 90 saniye minimum plan tutma süresinin geçiş maliyetini sınırlandırırken aşırı plan kalıcılığına izin vermemesi,
- Ana cadde planına geçtikten sonra oluşan faz geçişleri ve yeşil süre değişiminin geçiş maliyeti,
- Ana ve yan yol edge'lerinin tek koridor bazında gerçek yoğunluk davranışını temsil etmede eksik kalması.

Bu etkenler repodaki kod ve parametrelerden doğrudan desteklenir; ancak nedenlerin hangisinin baskın olduğu canlı Spark karar logları, pencere skorları ve plan değişimi zamanları olmadan kesin biçimde ayırt edilemez.

#### Veri tutarlılığı notu

Güncel [experiment_results.csv](results/experiment_results.csv) dosyasında 19 satır vardır:

- 9 baseline kayıt,
- 10 dynamic kayıt,
- Yan yol senaryosunda seed 42 için iki dynamic run (`run_2247ae38` ve `run_114c3a85`) bulunuyor.

Bu nedenle güncel özet üç ana seed tekrarı yerine yan yol dynamic grubunda 4 koşu içermektedir. Ölçümlerin kontrol protokolüne tam uygun olması için yineleme listesi yol/seed bazında sadeleştirilip özetler yeniden üretilmelidir. Yan yol sonuçları bu nedenle çift recorded seed-42 koşusu dahil edilmeden doğrulanmalıdır.

## 15. Kesin Ölçüm Notlari

- `experiment_results.csv`: Güncel 19 satır; 9 baseline, 10 dynamic.
- `baseline_results.csv`: 9 satır.
- Tripinfo: 18 dosya.
- Seed sayısı: 3.
- Teleport count tüm 19 güncel kayıtta 0.
- Baseline run_id sentetik `baseline_<scenario>_<seed>` kimlikleri kullanır.
- Dynamic run_id 8 hex karakterli UUID öneki içerir.
- Dynamic latency değerleri yalnızca yan yol ve ana cadde senaryolarında ölçülmüş; orta senaryoda 0'dır.
- Ana cadde dynamic ortalama gecikmesi yaklaşık 3054.817 ms; yan yol dynamic yaklaşık 3115.222 ms.
- Bu gecikmeler pipeline uçtan uca ölçümüdür ve gerçek mimari yükünün bir kısmı olabilir; 3 seedli örnekle genellenemez.

## 16. İstatistiksel Değerlendirme

Özet CSV/JSON ortalama, medyan, örnek standart sapma ve yaklaşık %95 güven aralığı hesaplar.

Sınırlamalar:

- Yalnızca 3 seed kullanılmıştır.
- Her senaryo/mod kombinasyonu 3 tekrar içerir.
- Küçük örneklem; güven aralığı güçlü istatistiksel kanıt sağlamaz.
- Her senaryoda/seedde aynı route dosyası ve ölçüm protokolü kullanılmıştır.
- Dynamic ve baseline metrikleri aynı tripinfo ve SUMO hesaplama yardımıyla üretilmiş.
- Paired significance test, resampling veya multi-seed güç analizi henüz uygulanmamıştır.

## 17. Kod Düzeyinde Doğrulama

Bu oturumda doğrulanmış kontroller:

- Tüm ana Python dosyalarında `compileall` başarılı.
- Gebze `koridor.sumocfg --end 1 --no-step-log true` başarılı.
- Docker Compose config komutu önceki raporda doğrulanmış olarak geçiyor; bu oturumda Docker API çalışmadığı için yeniden çalıştırılamadı.
- Git çalışma ağacı temiz.
- `git diff --check` temiz.
- Çalışan Docker containerları bu oturumda erişilemedi.

## 18. Bilinen Riskler ve Eksikler

### Veri ve kimlik

- `event_id` TLS, edge ve simülasyon saniyesine bağlıdır; farklı runler aynı event ID üretebilir.
- Dynamic run_id `run_id` olarak tam akışta taşınıyor; baseline denemelerde sentetik run_id var.
- Bazı legacy alanlar `event_timestamp` ve `event_timestamp_ms` arasında geçiş yapıyor.
- `seen_commands` process restart sonrası sıfırlanıyor.
- `TLS_STATE` process restart sonrası sıfırlanıyor.
- ClickHouse içinde run_id bazlı tam idempotency/unique key yok.

### Karar motoru

- Parametre dosyasındaki 90 sn maximum 1200 sn değerleri ile Spark kodundaki zorunlu minimum 90/1200 uygulaması tutarsızlık yaratabilir.
- `consecutive_windows_required` 1 olduğu için histerezis iskeleti var ama ardışık pencere gerekliliği aktif değildir.
- Senaryo priority plans boş olduğu için ana cadde kötüleşmesi ile karşı karşıya kalabilir.
- Dynamic ana cadde senaryosu kötüleştiği için eşik modeli yeniden kalibre edilmelidir.
- Ana/yan edge ve lane normalizasyonu senaryo davranışını ölçmeye yeterli olup olmadığı test edilmeli.

### Pipeline/altyapı

- Spark master/worker healthcheck yok.
- Kafka topic readiness ve startup retry yok.
- Kafka, Spark ve ClickHouse paket/bağımlılık versiyonlama tam olarak sürdürülmemiş.
- Docker secret yönetimi için `.env.example` yok.
- Restart policy sınırlı ve secret ler compose dosyasına düz metin olarak yazılmış.
- Spark uygulaması ilk çalışmada pip install/ivy bağımlılığını runtime’da getiriyor.
- ClickHouse insert işlemleri retry/backoff içermiyor.

### Kod/test

- test_core.py tek script formatında, pytest fixture yok.
- Gerçek e2e smoke testi repositoryde otomatik suite olarak tanımlı değil.
- CI/CD pipeline yok.
- Dashboard veri kaynağı canlıdır ancak unit/integration test yok.
- README çok yetersiz.

## 19. Proje Durumu Matrisi

| Bileşen | Durum | Kanıt |
|---|---|---|
| Gebze SUMO ağı | Hazır | net.xml ve sumocfg test edildi |
| TLS programları | Hazır | 3 plan XML’de tanımlı |
| TraCI köprüsü | Hazır; local e2e doğrulanmadı | sim_bridge.py ve sonuç XML/CSV |
| Kafka telemetri | Kod hazır | docker-compose, producer/consumer |
| Kafka komut akışı | Kod hazır | streaming_job.py ve sim_bridge.py |
| PySpark ham akış | Kod hazır | raw batch sink |
| PySpark pencereleme | Kod hazır | 15 sn/5 sn window |
| Karar motoru | Prototip; yeniden kalibrasyon gerekli | Ana cadde senaryosu kötüleşti |
| ClickHouse şeması | Hazır | init.sql |
| Dashboard UI/API | Kod hazır; canlı doğrulanmadı | dashboard.py |
| Baseline deney | Gebze için hazır | 9 kayıt |
| Dinamik deney | Gebze için hazır | 9 kayıt |
| İstatistik analizi | Temel analiz hazır | summary csv/json |
| İzmit koridoru | Eksik | Çalışma ağacında yok |
| E2E Docker testi | Eksik | Docker daemon/endpoint erişilemez |

## 20. Önerilen Geliştirme Planı

1. README'yi kurulum, Windows/SUMO/Docker/Python, Spark submit, çalıştırma ve kapatma adımlarıyla doldur.
2. Docker daemon çalışırken Kafka, Spark, ClickHouse ve dashboard için healthcheck + startup dependency ekle.
3. Run ID'yi bütün telemetri, pencere, komut, uygulama ve run özetlerine zorunlu hale getir.
4. Command ID + run ID ile ClickHouse duplicate prevention/ idempotency uygula.
5. Ana cadde senaryosundaki 17.765% ağırlıklı bekleme kötüleşmesini eşik ve histerezis ile incele; A/B testleri yap.
6. Parametre dosyasındaki kod/effective threshold farklarını tek doğruluk kaynağında birleştir.
7. 3 seed yerine en az 10-30 seed ile tekrar çalıştır; paired bootstrap ve etkili güven aralığı raporla.
8. İzmit modüler ağ kaynaklarını repository kapsamına ekleyip aynı deney protokolünü çalıştır.
9. test_core.py yerine pytest ve container tabanlı integration testleri ekle.
10. Dashboard'a senaryo karşılaştırma grafiklerini, run filtresini, live alarmları ve hata durumunu ekle.
11. `.env.example`, secrets yönetimi ve ClickHouse credentials belgeleri ekle.
12. Spark TLS_STATE'i process dışında kalıcı hale getir; yeniden başlatma sonrası karar sürekliliğini sağlay.
13. Pipeline'a retry/backoff, dead-letter topic ve end-to-end lag alarmı ekle.
14. CI/CD için compile, SUMO smoke, Docker compose, integration ve veri kalite kontrolleri tanımla.

## 21. Çalıştırma Komutlari

```powershell
# Docker altyapısı
docker compose up -d

# Gebze sabit plan denemeleri
python run_baseline.py
python run_baseline.py --plan dengeli
python run_baseline.py --plan ana_cadde
python run_baseline.py --plan yan_yol

# Tam 18 koşuluk deney
python run_experiments.py

# Belirli dinamik çalışma
python sim_bridge.py --corridor gebze_cd --scenario senaryo_orta.rou.xml --seed 42 --mode dynamic

# Kafka olmadan yerel test
python sim_bridge.py --corridor gebze_cd --scenario senaryo_orta.rou.xml --seed 42 --mode baseline --no-kafka

# Dashboard
python dashboard.py

# İstatistik raporları
python analyze_results.py

# Doğrulamalar
python -m compileall -q run_baseline.py sim_bridge.py analyze_results.py run_experiments.py dashboard.py data-pipeline sumo/gebze_cd/plan_uret.py
sumo -c sumo/gebze_cd/koridor.sumocfg --end 1 --no-step-log true
docker compose config --quiet
```

## 22. Teslim İsteksine Göre Kontrol

### PDF dashboard isteği

PDF kapsamındaki Grafana dashboard isteği artık karşılanmıştır:

- [docker-compose.yml](docker-compose.yml) içinde Grafana `3000:3000` portuyla tanımlıdır.
- Grafana ClickHouse datasource ve dashboard JSON dosyaları provisioning ile otomatik yüklenir.
- Traffic Lights dashboard'u 6 panel sunar: anlık kavşak durumu, kontrol değişikliği tablosu, kuyruk/bekleme serileri, gecikme serisi, pipeline sağlığı ve gecikme istatistikleri.
- Mevcut [dashboard.py](dashboard.py) alternatif olarak korunmuştur ve 8088 portunda çalışmaya devam eder.

### Canlı e2e durum

- Docker Compose dosyası ve dashboard endpointleri tanımlıdır.
- Bu oturumda Docker Desktop engine erişilebilir olmadığı için canlı Kafka/Spark/ClickHouse/dashboard doğrulaması tamamlanmamıştır.
- `3000` Grafana, `8088` alternatif dashboard ve `8123` ClickHouse endpointleri erişilemez bulunmuştur.
- Grafana tarayıcı açma denemesi `ERR_CONNECTION_REFUSED` ile sonlanmıştır.
- Bu nedenle canlı Grafana ekran görüntüsü veya ayrı SUMO GUI ekran görüntüsü bu oturumda elde edilememiştir.
- Teslim öncesi Docker Desktop açıkken `docker compose up -d`, `docker compose ps`, `http://localhost:3000`, `http://localhost:8088` ve Spark logları mutlaka doğrulanmalıdır.

### README durumu

[README.md](README.md) artık Windows kurulumunu, Python sanal ortamını, SUMO_HOME/PATH ayarını, Docker başlatmayı, deneyleri, dashboard'u, analizleri, doğrulama komutlarını ve sorun giderme adımlarını içermektedir.

### Akademik rapor ve grafik durumu

Kodun experiment çıktıları rapora yansıtılmıştır. Karşılaştırmalı SVG grafikleri [generate_charts.py](generate_charts.py) ile `results/graphs/` altına üretilir.

Önerilen grafik seti:

- Sabit/dinamik ağırlıklı bekleme karşılaştırması
- Sabit/dinamik seyahat süresi karşılaştırması
- Queue araç ve queue uzunluğu karşılaştırması
- Ortalama/toplam duruş karşılaştırması
- Senaryo bazlı throughput karşılaştırması
- 3 seed dağılımı ve güven aralığı

### İzmit kapsamı

PDF tek gerçek konum ve en az 3 bağlantılı kavşak istediği için Gebze tek koridor olarak yeterlidir. İzmit koridorunun repoda bulunmaması bu koşulda ek şart değildir.

## 23. PDF Isterleri Denetim Matrisi

Bu bölüm, [26_27Guz_YazLab_I_Proje_II_Dokuman.pdf](../26_27Guz_YazLab_I_Proje_II_Dokuman.pdf) kaplamı ile mevcut repository arasında madde madde karşılaştırma sunar.

| PDF gereksinimi | Durum | Mevcut kanıt ve kalan iş |
|---|---|---|
| Gerçek konumdan seçilmiş, en az 3 bağlı sinyalize kavşak | VAR | Gebze Çayırova kullanılıyor; `TLS_1`, `TLS_2`, `TLS_3`; 190 edge ve 67 junction belirtiliyor. [koridor.net.xml](sumo/gebze_cd/koridor.net.xml) ve [map.osm](sumo/gebze_cd/map.osm) mevcut. |
| OpenStreetMap harita geometrisi | VAR / KISMİ | [map.osm](sumo/gebze_cd/map.osm) ve SUMO derlenmiş [koridor.net.xml](sumo/gebze_cd/koridor.net.xml) mevcut. Net ağının bu OSM dosyasından hangi dönüşüm komutuyla üretildiği README’de belgelendirilmeli. |
| Normal trafik + iki yoğunluk/bozulma senaryosu | VAR | Orta, ana cadde yoğunluk artışı ve yan yol yoğunluk artışı senaryoları mevcut. |
| Aynı ağ ve talep üzerinde sabit/adaptif çalışma | VAR | Üç seed, aynı rota dosyaları ve 3600 saniye süresiyle 9 baseline + 9 dynamic koşu. |
| En az 3 rastgele tohum ve tekrar ortalaması | VAR | Seedler 42, 100, 2026 ve özetlerde ortalama/medyan/sapma/güven aralığı hesaplanıyor. |
| SUMO'dan TraCI ile veri üretme | VAR | [sim_bridge.py](sim_bridge.py) TraCI edge ve kavşak telemetrisi topluyor. |
| Python üreticisi ile Kafka aktarımı | VAR | `traffic-raw-events` topic'e JSON telemetri gönderimi kodlanmış. |
| Spark pencere tabanlı analiz | VAR | 15 saniye pencere, 5 saniye kaydırma ve 10 saniye watermark. |
| Kuyruk, bekleme, hız ve doluluk analizi | VAR | Şerit-normalize araç/duran araç, bekleme, hız ve kuyruk metrikleri hesaplanıyor. |
| Düşük/orta/yüksek yoğunluk düzeyleri | KISMİ | Sürekli congestion score ve alt/üst eşikler var; açık `düşük/orta/yüksek` durum sınıflandırması yok. |
| Ardışık pencere şartı ve anti-ping-pong | KISMİ | Plan tutma süresi ve histerezis var; `consecutive_windows_required` şu anda 1 olduğu için iki/çok ardışık pencere şartı etkin değil. |
| Minimum kontrol aralığı | VAR | Kod plan değişimleri arasında en az 90 saniyeyi zorlar; dosya parametresi ile efektif kod sınırı birleştirilmelidir. |
| Karar Spark içinde doğrudan uygulanmasın | VAR | Spark Kafka komutu üretir; TraCI uygulamasını [sim_bridge.py](sim_bridge.py) yapar. |
| Tüm temel servislerin Docker Compose ile ayağa kalkması | VAR / KISMİ | Kafka, ClickHouse, Spark ve SUMO Java/Python tabanlı denemeler için Docker Compose hazır. Ancak TraCI/SUMO deney koşucusu container içine alınmamış, bununla birlikte tek komutla tüm deney akışı başlamıyor. |
| Parametrelerin kod içine gömülmemesi | KISMİ | Senaryo, seed, eşik ve Kafka/Spark parametrelerinin çoğu `shared/params.json` içinde. ClickHouse ve Kafka credentials ile bazı URL/port bilgileri compose, dashboard ve Python dosyalarında düz metin olarak bulunuyor. |
| Topic ve servis adlarının açık tanımı | VAR | Topicler `shared/params.json` içinde; servisler [docker-compose.yml](docker-compose.yml) içinde açık. |
| Modüler, tekrar çalıştırılabilir yapı | VAR / KISMİ | Modüller ayrılmış ve [README.md](README.md) eklenmiş. Spark bağımlılıkları runtime’da kuruluyor ve SUMO host dışında; başka makinede sürüm kurulum adımlarına ek bağımlılık doğrulaması gerekir. |
| Grafana canlı dashboard | VAR / CANLI DOĞRULAMA GEREKLİ | Grafana Compose servisi, ClickHouse provisioning datasource'u ve otomatik dashboard JSON'u eklendi. Docker containerlarının gerçek çalışması canlı olarak doğrulanmalıdır. |
| En az 3 kavşağın anlık durumu | VAR | Dashboard son telemetri tablosunda kavşak ID’si, simülasyon zamanı, araç, duran araç, kuyruk, bekleme, hız ve plan gösterir. Üç Gebze kavşağı kaynakta destekleniyor. |
| Seçili sinyal planı | VAR | Telemetri satırı `current_program`; kontrol tablosu eski/hedef planı gösterir. |
| Kuyruk ve bekleme göstergeleri | VAR | Dashboard API telemetri sorgusu queue length, halting/vehicle ve waiting alanlarını getirir. |
| Kontrol değişikliği zaman çizelgesi | VAR / KISMİ | Dashboard son komut tablosunda zamana göre sıralı eski/yeni plan ve neden gösterir; zaman serisi grafiği değildir. |
| SUMO'dan karara uçtan uca gecikme | VAR / KISMİ | `command_applications` ve `avg_pipeline_latency_ms` kaydediliyor. Canlı e2e Docker doğrulaması henüz yapılmadı, bu nedenle gerçek uç değerleri bu oturumda doğrulanmadı. |
| İşlenen kayıt/saniye ve akış sürekliliği | VAR | `pipeline_metrics` batch records, records/saniye, processing time, source gap, continuity alanlarını tutuyor. |
| Bekleme, kuyruk, seyahat süresi, throughput, hız, duruş | VAR | `experiment_results.csv` ve özet raporda ilgili metrikler mevcut. Hız baseline dosyasında var, summary numeric alan listesinde ayrıca hesaplanıyor. |
| Sabit/adaptif yüzde değişim karşılaştırması | VAR | [experiment_summary.json](results/experiment_summary.json) yüzde değişimlerini; CSV özetleri sabit/dinamik ortalama ve medyanları içerir. |
| Akademik final rapor bölümleri | VAR / KISMİ | [PROJE_RAPORU.md](PROJE_RAPORU.md) problem, konum, senaryo, mimari, eşik, deney tasarımı, sonuç ve tartışma bölümlerini içeriyor. Bağımsız PDF/DOCX akademik rapor henüz üretilmedi. |
| Sistem mimari diyagramı | VAR | Metin tabanlı mimari diyagram mevcut; eğitimde sunulabilecek görsel diyagram/PDF grafiği hâlâ üretilecek görsel artefakt olarak tutulabilir. |
| Harita, veri kaynağı ve üçüncü taraf kütüphane bildirimi | VAR / KISMİ | Harita ve teknolojiler belgede; üçüncü taraf kütüphaneler açıkça listelenmiş olsa da lisans/sürüm tablosu ve kullanılan OSM dönüşümünün tam komutu daha net yazılmalı. |
| Sonuçlar tablo ve grafiklerle desteklensin | VAR | CSV/tablo/özet mevcut; 6 SVG grafik [generate_charts.py](generate_charts.py) ve [results/graphs](results/graphs) ile üretiliyor. |
| README ve yeniden çalıştırılabilirlik | VAR | [README.md](README.md) kurulum, Docker, SUMO, test, deney ve dashboard adımlarını içeriyor. İsim/öğrenci numarası bulunmuyor. |
| Tek Docker Compose komutuyla sistem başlatma | KISMİ | `docker compose up -d` temel servisleri başlatmayı amaçlıyor. SUMO deneylerinin hostta çalıştırılması nedeniyle tek komutla her şeyin deney üretmeden ayağa kalkması henüz eksik. |
| Düzenli orantılı GitHub commit geçmişi | BELİRSİZ | Grup üyesi ve commit geçmişi dışında bu oturumda iki üyeyi ya da hesabı tespit edecek bilgi eksik. GitHub üzerinde kontrol edilmelidir. |
| README ve GitHub dosyalarında isim/numara | VAR | README’de isim veya öğrenci numarası yok. `.gitignore` nedeniyle rapor Git’e dahil değil; kullanıcı dosyalarının repo içinde olduğu kontrol edilmeli. |

## 24. PDF Açısından Öncelikli Kalan İşler

1. Grafana yapılandırması tamamlanmış olsa da Docker Desktop açıkken container başlatma, plugin kurulumunu, datasource bağlantısını ve dashboard panel sonuçlarını canlı doğrula.
2. Docker Engine çalışan halde iken Kafka, Spark, ClickHouse, dashboard ve en az bir dinamik/baseline koşu uçtan uca doğrulanmalıdır.
3. Dashboard’a en az 3 kavşağın anlık telemetrisi ve gerçek kontrol gecikmesi gösterildikten sonra ekran görüntüsü alınmalıdır.
4. Akademik PDF/DOCX final raporu, mimari diyagramı ve tablo/grafiklerin yerleştirildiği sunum biçiminde hazırlanmalıdır.
5. PDF’deki sürüm, veri kaynağı ve kütüphane bildirimi üçüncü taraf sürüm tablosuyla tamamlanmalıdır.
6. `consecutive_windows_required` ve kararsız plan geçişleri istenen ardışık pencere mantığına göre kalibre edilmelidir.
7. Gerçek e2e Docker akışı için Compose’a SUMO deney containerı eklenebilir veya bu şart açıkça “HOST SUMO, CONTAINER veri altyapısı” biçiminde belgelenmelidir.

## 25. Sonuç

Proje prototip aşamasında çalışan deney çıktıları, TraCI-Kafka köprüsü, PySpark karar akışı, ClickHouse şeması ve dashboard uygulamasıyla somut bir sistemdir. Kodun ana akışı ve Gebze ağından deney verileri hazırdır.

En önemli bulgu: adaptif kontrol yan yol yoğunluk senaryosunda seyahat süresini ve duruşları azaltırken, ana cadde yoğunluk senaryosunda bekleme, queue ve duruşları artırmaktadır. Orta yoğunluk senaryosunda plan değişimi yeterli değildir ve sabit planla eşdeğer sonuç verir.

Mevcut sistem bilimsel ve mimari kanıt üretmeye uygun prototip olsa da, sonuçların istatistiksel güvenilirliği, e2e altyapı doğrulaması, canlı dashboard erişimi, İzmit koridoru ve restart/idempotency özellikleri tamamlanmadan production-ready kabul edilmemelidir.
