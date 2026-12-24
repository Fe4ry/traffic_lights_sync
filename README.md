# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi (`traffic_lights_sync`)

SUMO/TraCI, Apache Kafka, Spark Structured Streaming, ClickHouse ve Grafana kullanarak kavşak trafik ışıklarını canlı telemetri verilerine göre yöneten uçtan uca bir akış (streaming) simülasyon ve analiz sistemidir.

---

## 1. Proje Özeti

Bu projede amaç, klasik sabit süreli sinyal planları (`dengeli`) ile gerçek zamanlı trafik yoğunluğuna tepki veren adaptif sinyal kontrolünü aynı koridor, aynı rota dosyaları ve aynı rastgelelik tohumları (`seed`) üzerinde karşılaştırmaktır.

- **Kontrol Yaklaşımı:** Sistemde makine öğrenmesi **kullanılmamaktadır**. Karar mekanizması tamamen **ölçülebilir eşik (threshold) tabanlı** adaptif kurallara, kayan pencere (sliding window) ortalamalarına, histerezis (dengeye dönüş) eşiklerine ve minimum plan tutma süresine (`min_plan_hold_sec`) dayanır.
- **Aktif Koridor:** `gebze_cd` (`TLS_1`, `TLS_2`, `TLS_3` kavşakları).
- **Geçerli Sinyal Planları:** `dengeli`, `ana_cadde`, `yan_yol`.
- **Tek Kaynak Konfigürasyon:** Topic adları, portlar, koridor/kavşak kenar eşleşmeleri, simülasyon süreleri ve karar eşikleri [shared/params.json](shared/params.json) dosyasında merkezi olarak tanımlanır.

---

## 2. Sistem Mimarisi

```text
OpenStreetMap (map.osm)
        │
        ▼
  SUMO Yol Ağı (koridor.net.xml) + Trafik Senaryoları (*.rou.xml)
        │
        ▼
  sim_bridge.py (TraCI + Kafka Producer / Consumer)
        │                                  ▲
        │ traffic-raw-events               │ traffic-signal-commands
        ▼                                  │
  Apache Kafka (KRaft, :9094 / :9092) ─────┘
        │
        ▼
  Spark Structured Streaming (data-pipeline/streaming_job.py)
  ├─ 15 sn pencere / 5 sn kayma (watermark: 10 sn)
  ├─ Eşik kontrolü & histerezisli karar motoru
  └─ ClickHouse yazımı (HTTP JSONEachRow)
        │
        ▼
  ClickHouse (traffic_db, :8123 / :9000)
        │
        ├──► Grafana (http://localhost:3000) — Traffic Lights Live Dashboard
        └──► dashboard.py (http://localhost:8088) — Yerel canlı izleme arayüzü
```

### Bileşen Tablosu

| Bileşen / Servis | Konteyner / Dosya | İmaj / Teknoloji | Görevi |
| :--- | :--- | :--- | :--- |
| **Kafka** | `traffic-kafka` ([docker-compose.yml](docker-compose.yml)) | `apache/kafka:3.7.1` (KRaft) | `traffic-raw-events` ve `traffic-signal-commands` topic'lerini taşır |
| **Spark Master** | `traffic-spark-master` ([docker-compose.yml](docker-compose.yml)) | `apache/spark:3.5.3` | Spark küme yöneticisi ve Web UI (`:8080`) |
| **Spark Worker** | `traffic-spark-worker` ([docker-compose.yml](docker-compose.yml)) | `apache/spark:3.5.3` | Spark akış işlerini çalıştırır (`-m 2G -c 2`) |
| **Spark Streaming App** | `traffic-spark-app` ([data-pipeline/streaming_job.py](data-pipeline/streaming_job.py)) | PySpark + `spark-sql-kafka-0-10_2.12:3.5.3` | Canlı telemetriyi pencereleyip eşik tabanlı sinyal komutu üretir |
| **SUMO Simülasyon** | `traffic-sumo-sim` ([Dockerfile.sumo](Dockerfile.sumo), [sim_bridge.py](sim_bridge.py)) | `python:3.11-slim` + `eclipse-sumo` / `traci` | Telemetri üretir, gelen sinyal komutlarını kavşaklara uygular |
| **ClickHouse** | `traffic-clickhouse` ([clickhouse/init.sql](clickhouse/init.sql)) | `clickhouse/clickhouse-server:24.8` | Ham telemetri, pencere metrikleri, komutlar ve koşu özetlerini saklar |
| **Grafana** | `traffic-grafana` ([grafana/](grafana/)) | `grafana/grafana:latest` + `grafana-clickhouse-datasource` | ClickHouse verilerini canlı panellerde görselleştirir |
| **Yerel Dashboard** *(opsiyonel)* | [dashboard.py](dashboard.py) | Python `http.server` | ClickHouse üzerinden `http://localhost:8088` canlı tablo görünümü sunar |

### ClickHouse Tabloları (`traffic_db`)

[clickhouse/init.sql](clickhouse/init.sql) ile oluşturulan tablolar:

- `raw_telemetry`: Kenar bazlı ham simülasyon telemetrisi
- `windowed_metrics`: 15 saniyelik kayan pencere özet metrikleri
- `signal_commands`: Spark karar motorunun ürettiği sinyal değişim komutları
- `command_applications`: TraCI tarafından uygulanan komutlar ve uçtan uca gecikmeler
- `pipeline_metrics`: Batch işleme süresi, kayıt/saniye ve kaynak sürekliliği
- `simulation_runs`: Koşu bazlı KPI özetleri

### Temel Karar Eşikleri ([shared/params.json](shared/params.json))

- Kayan pencere: `15` sn (`spark_window_sec`), kayma adımı: `5` sn (`spark_slide_sec`)
- Normalizasyon eşikleri: `vehicles_per_lane_threshold = 5.0`, `halting_per_lane_threshold = 3.5`, `avg_waiting_sec_threshold = 25.0`
- Plan geçiş / kararlılık: `consecutive_windows_required = 1`, `min_plan_hold_sec = 90`, `max_priority_sec = 1200`
- Giriş/çıkış skor eşikleri: `ana_cadde_entry_threshold = 0.75` (`TLS_1`, `TLS_3`), `yan_yol_entry_threshold = 1.60` (`TLS_1`, `TLS_2`, `TLS_3`), `ana_relaxed_threshold = 1.00`, `yan_to_ana_ratio = 1.25`, `balanced_exit_threshold = 0.60`

---

## 3. Kurulum ve Tek Komutla Çalıştırma

### Ön Koşullar

- [Docker](https://www.docker.com/) ve Docker Compose (`docker compose` v2)

*(Yerel olarak deney veya grafik scriptlerini çalıştırmak isterseniz ayrıca Python 3.10+, SUMO ve `requirements.txt` bağımlılıkları gerekir.)*

### Tek Komutla Başlatma

```bash
docker compose up -d --build
```

Bu komut Kafka, ClickHouse, Grafana, Spark Master/Worker/App ve varsayılan `sumo-sim` konteynerlerini ayağa kaldırır. `sumo-sim` varsayılan olarak şu komutla çalışır:

```text
python sim_bridge.py --corridor gebze_cd --scenario senaryo_yanyol_yogunluk.rou.xml --seed 42 --mode dynamic
```

### Erişim Adresleri ve Portlar

| Servis | Adres / Port | Kimlik Bilgisi / Not |
| :--- | :--- | :--- |
| **Grafana** | `http://localhost:3000` | Kullanıcı: `admin` / Şifre: `admin` (`Traffic Lights Live Dashboard` otomatik yüklenir) |
| **Spark Master UI** | `http://localhost:8080` | Spark küme ve uygulama durumu |
| **Spark Master RPC** | `localhost:7077` | Spark Worker ve `spark-submit` bağlantısı |
| **ClickHouse HTTP** | `http://localhost:8123` | DB: `traffic_db`, kullanıcı: `default` / şifre: `traffic_pass` |
| **ClickHouse Native** | `localhost:9000` | Native TCP istemci bağlantısı |
| **Kafka (Host)** | `localhost:9094` | Docker içi adres: `kafka:9092` |
| **Yerel Dashboard** *(opsiyonel)* | `http://localhost:8088` | `python dashboard.py` çalıştırıldığında açılır |

### Log İzleme ve Kapatma

```bash
# Konteyner durumlarını ve logları kontrol etme
docker compose ps
docker compose logs -f spark-app sumo-sim

# Sistemi durdurma
docker compose down
```

### Yerel Deney ve Grafik Scriptleri

```bash
# Tüm 18 deney koşusunu (9 sabit + 9 adaptif) çalıştırır
python run_experiments.py

# Sadece sabit plan (baseline) koşularını çalıştırır
python run_baseline.py --plan dengeli

# results/experiment_results.csv üzerinden özet CSV/JSON üretir
python analyze_results.py

# results/experiment_summary.json üzerinden SVG grafikleri üretir
python generate_charts.py
```

---

## 4. Proje Klasör Yapısı

```text
traffic_lights_sync/
├── docker-compose.yml              # Kafka, ClickHouse, Grafana, Spark ve SUMO servis tanımları
├── Dockerfile.sumo                 # SUMO/TraCI simülasyon konteyneri imajı
├── requirements.txt                # Python bağımlılıkları (kafka-python-ng, clickhouse-connect, pyspark)
├── sim_bridge.py                   # SUMO/TraCI <-> Kafka köprüsü, kuyruk hesaplama ve ClickHouse özet kaydı
├── run_baseline.py                 # Sabit sinyal planı (baseline) deney koşucusu
├── run_experiments.py              # Sabit ve adaptif 18 koşuluk deney orkestrasyonu
├── analyze_results.py              # Deney çıktılarından özet/karşılaştırma CSV ve JSON üreticisi
├── generate_charts.py              # experiment_summary.json dosyasından SVG grafik üreticisi
├── dashboard.py                    # ClickHouse verilerini okuyan hafif yerel izleme sunucusu (:8088)
├── shared/
│   └── params.json                 # Topic, port, koridor, eşik ve mesaj şeması sözleşmesi
├── clickhouse/
│   └── init.sql                    # traffic_db veritabanı ve tablo şemaları
├── data-pipeline/
│   ├── streaming_job.py            # Spark Structured Streaming pencereleme ve karar motoru
│   └── test_core.py                # Çekirdek akış mantığı testleri
├── grafana/
│   ├── dashboards/
│   │   └── traffic_lights.json     # Hazır Traffic Lights Live Dashboard tanımı
│   └── provisioning/
│       ├── dashboards/dashboards.yml
│       └── datasources/clickhouse.yml
├── sumo/
│   └── gebze_cd/
│       ├── koridor.net.xml         # OpenStreetMap'ten üretilmiş Gebze koridoru yol ağı
│       ├── koridor.sumocfg         # Varsayılan SUMO yapılandırması
│       ├── map.osm                 # Kaynak OpenStreetMap harita verisi
│       ├── tls_plans.add.xml       # dengeli, ana_cadde ve yan_yol sinyal planları
│       ├── plan_uret.py            # Alternatif TLS planlarını üreten script
│       ├── kurallar.md             # Yol ağı geliştirme kuralları
│       ├── senaryo_orta.rou.xml
│       ├── senaryo_ana_cadde_yogunluk_artisi.rou.xml
│       └── senaryo_yanyol_yogunluk.rou.xml
└── results/
    ├── baseline_results.csv        # Sabit plan koşu sonuçları
    ├── experiment_manifest.json    # Deney protokolü ve rota SHA-256 doğrulama özetleri
    ├── experiment_results.csv      # 18 koşuluk ham sonuç tablosu
    ├── experiment_summary.csv      # Senaryo/mod bazlı istatistiksel özet (CSV)
    ├── experiment_summary.json     # Senaryo/mod bazlı özet ve yüzde değişimler (JSON)
    ├── graphs/                     # generate_charts.py tarafından üretilen 6 SVG grafik
    └── tripinfo/                   # Koşu bazlı SUMO tripinfo XML çıktıları
```

---

## 5. Deneyler ve Sonuç Dosyaları

Deney protokolü (`gebze_cd` koridoru, `3600` sn süre, ilk `300` sn ısınma / `300–3600` sn ölçüm aralığı, seed'ler: `42`, `100`, `2026`):

- **`results/experiment_results.csv`:** 3 senaryo × 3 seed × 2 mod (`baseline` / `dynamic`) olmak üzere toplam **18 koşunun** tekil sonuçlarını içerir (`avg_waiting_sec`, `weighted_waiting_sec`, `avg_travel_time_sec`, `completed_vehicles`, `throughput_vph`, `avg_queue_vehicles`, `avg_queue_length_m`, `avg_stop_count`, `total_stop_count`, `teleport_count`, `applied_commands`, `avg_pipeline_latency_ms`).
- **`results/experiment_summary.csv` ve `results/experiment_summary.json`:** Her senaryo ve mod için ortalama (`mean`), medyan (`median`), standart sapma (`std`), `%95` güven aralığı (`ci95`) ve sabit-adaptif yüzde değişimlerini sunar.
- **`results/experiment_manifest.json`:** Adil karşılaştırma protokolü bilgilerini ve kullanılan üç `.rou.xml` dosyasının SHA-256 özetlerini saklar.

### Özet Karşılaştırma Tablosu (`results/experiment_summary.json`)

| Senaryo | Mod | Ort. Bekleme (sn) | Ağırlıklı Bekleme (sn) | Seyahat Süresi (sn) | Throughput (araç/saat) | Kuyruk (m) | Ort. Duruş | Uygulanan Komut |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `senaryo_orta` | Sabit (`dengeli`) | 11.611 | 16.228 | 227.292 | 1310.182 | 9.684 | 3.924 | 0.0 |
| `senaryo_orta` | Adaptif | 11.611 | 16.228 | 227.292 | 1310.182 | 9.684 | 3.924 | 0.0 |
| `senaryo_ana_cadde_yogunluk_artisi` | Sabit (`dengeli`) | 14.565 | 16.988 | 355.315 | 1580.000 | 17.228 | 6.263 | 0.0 |
| `senaryo_ana_cadde_yogunluk_artisi` | Adaptif | 16.335 | 20.006 | 414.237 | 1581.818 | 22.396 | 10.808 | 6.333 |
| `senaryo_yanyol_yogunluk` | Sabit (`dengeli`) | 15.921 | 21.069 | 331.657 | 1353.455 | 11.028 | 5.053 | 0.0 |
| `senaryo_yanyol_yogunluk` | Adaptif | 15.650 | 20.751 | 312.938 | 1422.909 | 10.592 | 4.513 | 1.333 |

### Üretilen Grafikler (`results/graphs/`)

[generate_charts.py](generate_charts.py) mevcut repoda `results/graphs/` klasörü altında **6 adet SVG** grafik üretmektedir:

- `results/graphs/weighted_waiting_sec.svg`: Sabit ve adaptif modda ağırlıklı bekleme süresi (sn) karşılaştırması
- `results/graphs/avg_travel_time_sec.svg`: Sabit ve adaptif modda ortalama seyahat süresi (sn) karşılaştırması
- `results/graphs/avg_queue_vehicles.svg`: Sabit ve adaptif modda ortalama kuyruk araç sayısı karşılaştırması
- `results/graphs/avg_queue_length_m.svg`: Sabit ve adaptif modda ortalama kuyruk uzunluğu (m) karşılaştırması
- `results/graphs/avg_stop_count.svg`: Sabit ve adaptif modda araç başına ortalama duruş sayısı karşılaştırması
- `results/graphs/throughput_vph.svg`: Sabit ve adaptif modda saatlik tamamlanan araç sayısı (araç/saat) karşılaştırması

---

## 6. Lisans ve Veri Kaynakları

- **Harita Verisi:** [OpenStreetMap](https://www.openstreetmap.org/) (`sumo/gebze_cd/map.osm`) — ODbL lisansı kapsamında.
- **Trafik Simülasyonu:** [Eclipse SUMO](https://eclipse.dev/sumo/) (`eclipse-sumo`, `traci`, `sumolib`).
- **Temel Altyapı ve Kütüphaneler:**
  - Apache Kafka `3.7.1`
  - Apache Spark `3.5.3` / `pyspark==3.5.3` / `spark-sql-kafka-0-10_2.12:3.5.3`
  - ClickHouse `24.8` / `clickhouse-connect==0.8.6`
  - `kafka-python-ng==2.2.3`
  - Grafana (`grafana/grafana:latest`) ve `grafana-clickhouse-datasource`
  - Docker ve Docker Compose
