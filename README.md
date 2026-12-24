# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

Bu proje, **OpenStreetMap** tabanlı gerçek bir yol ağı (**Gebze Caddesi koridoru**, `gebze_cd`) üzerinde **SUMO** trafik simülasyonundan üretilen telemetri verilerini **Apache Kafka** ve **Spark Structured Streaming** üzerinden gerçek zamanlı işleyen, ölçülebilir **eşik (threshold) tabanlı** karar ve **hysteresis** (asgari plan tutma süresi / gecikme) mantığıyla sinyal planlarını dinamik olarak güncelleyen, sonuçları **ClickHouse** veritabanında saklayıp **Grafana** üzerinde canlı izleyen uçtan uca bir büyük veri ve adaptif trafik kontrol sistemidir.

Sistemde makine öğrenmesi veya pekiştirmeli öğrenme kullanılmamıştır. Tüm sinyal geçiş kararları [shared/params.json](shared/params.json) dosyasında tanımlanan deterministik, şerit sayısına göre normalize edilmiş yoğunluk ve bekleme süresi eşiklerine dayanır.


---

## Sistem Mimarisi ve Veri Akışı

Aşağıdaki diyagram, sistemin uçtan uca veri akışını ve **TraCI** geri besleme döngüsünü göstermektedir. Mimaride **analiz katmanı** (Spark Structured Streaming pencereleme ve metrik agregasyonu) ile **kontrol/karar katmanı** (eşik kontrolü, hysteresis ve komut üretimi) birbirinden mantıksal olarak ayrık tutulmuştur.

```mermaid
flowchart LR
    OSM["OpenStreetMap (map.osm)"] --> SUMO["SUMO Simülasyonu (koridor.net.xml)"]
    SUMO -->|"TraCI Telemetri"| PROD["Kafka Producer (sim_bridge.py)"]
    PROD -->|"topic: traffic-raw-events"| KAFKA["Apache Kafka (kafka:9092 / localhost:9094)"]
    KAFKA -->|"Structured Streaming"| SPARK["Spark Analiz Katmanı (streaming_job.py)"]
    SPARK -->|"Ham & Pencerelenmiş Metrikler"| CH["ClickHouse (traffic_db)"]
    SPARK -->|"15s pencere / 5s kaydırma"| DEC["Eşik Kontrolü & Karar Servisi (Hysteresis)"]
    DEC -->|"topic: traffic-signal-commands"| KAFKA
    DEC -->|"Komut Kayıtları & Gecikme"| CH
    KAFKA -->|"Komut Tüketimi"| PROD
    PROD -->|"TraCI setProgram() Geri Besleme"| SUMO
    CH -->|"SQL / HTTP :8123"| GRAF["Grafana Dashboard (:3000)"]
```

### Kullanılan Teknolojiler ve Görevleri

| Teknoloji / Bileşen | Sürüm / İmaj | Görevi |
| :--- | :--- | :--- |
| **OpenStreetMap & SUMO** | `eclipse-sumo`, `traci`, `sumolib` | Gerçek yol ağı geometrisi (`map.osm` → `koridor.net.xml`) ve mikroskobik trafik simülasyonu |
| **Python Simülasyon Köprüsü** | `python:3.11-slim` (`sim_bridge.py`) | TraCI üzerinden telemetri toplama, Kafka'ya üretme, komut tüketip sinyal planını uygulama |
| **Apache Kafka** | `apache/kafka:3.7.1` (KRaft) | `traffic-raw-events` ve `traffic-signal-commands` konuları üzerinden olay tabanlı mesajlaşma |
| **Apache Spark** | `apache/spark:3.5.3` | Structured Streaming ile 15 sn pencereli / 5 sn kaydırmalı metrik hesaplama ve karar üretimi |
| **ClickHouse** | `clickhouse/clickhouse-server:24.8` | Zaman serisi telemetri, pencere metrikleri, sinyal komutları ve koşu özetlerini depolama (`traffic_db`) |
| **Grafana** | `grafana/grafana:latest` | `grafana-clickhouse-datasource` eklentisi ile canlı izleme panosu |
| **Docker & Docker Compose** | Compose v2 | Tüm servislerin izole, tekrarlanabilir ve tek komutla orkestrasyonu |

### Eşik Tabanlı Karar ve Hysteresis Parametreleri

[shared/params.json](shared/params.json) dosyasında tanımlı karar eşikleri:

| Parametre | Değer | Açıklama |
| :--- | :---: | :--- |
| `spark_window_sec` | `15` | Kayan pencere uzunluğu (saniye) |
| `spark_slide_sec` | `5` | Pencere kaydırma adımı (saniye) |
| `vehicles_per_lane_threshold` | `5.0` | Şerit başına araç yoğunluğu eşiği |
| `halting_per_lane_threshold` | `3.5` | Şerit başına duran araç eşiği |
| `avg_waiting_sec_threshold` | `25.0` | Ortalama bekleme süresi eşiği (saniye) |
| `consecutive_windows_required` | `1` | Karar için gereken ardışık pencere sayısı |
| `min_plan_hold_sec` | `90` | Plan değişimi sonrası asgari tutma süresi (hysteresis) |
| `max_priority_sec` | `1200` | Öncelikli planın azami açık kalma süresi (saniye) |
| `ana_cadde_entry_threshold` | `0.75` | `ana_cadde` planına geçiş eşiği (`TLS_1`, `TLS_3`) |
| `yan_yol_entry_threshold` | `1.60` | `yan_yol` planına geçiş eşiği (`TLS_1`, `TLS_2`, `TLS_3`) |
| `ana_relaxed_threshold` | `1.00` | Ana yol rahatlama eşiği |
| `yan_to_ana_ratio` | `1.25` | Yan yol / ana yol yoğunluk oranı eşiği |
| `balanced_exit_threshold` | `0.60` | `dengeli` plana geri dönüş eşiği |

### Kafka Konuları (Topics) ve Veri Sözleşmesi

* **Ham Telemetri:** `traffic-raw-events` (`TRAFFIC_TELEMETRY`)
* **Sinyal Komutları:** `traffic-signal-commands` (`SIGNAL_PLAN_CHANGE`)
* **Geçerli Sinyal Programları (`gebze_cd`):** `dengeli` (varsayılan/baseline), `ana_cadde`, `yan_yol`
* **Aktif Kavşak TLS Kimlikleri (`gebze_cd`):** `TLS_1`, `TLS_2`, `TLS_3`

---

## Kurulum ve Tek Komutla Çalıştırma

### Ön Koşullar

* **Docker** ve **Docker Compose** (v2) kurulu olmalıdır.
* Gerekli portlar (`3000`, `7077`, `8080`, `8123`, `9000`, `9094`) yerel makinede boş olmalıdır.

### Başlatma

Tüm yığını (`kafka`, `clickhouse`, `grafana`, `spark-master`, `spark-worker`, `spark-app`, `sumo-sim`) tek komutla derleyip başlatmak için:

```bash
docker compose up -d --build
```

Varsayılan `sumo-sim` servisi `gebze_cd` koridorunu `senaryo_yanyol_yogunluk.rou.xml`, `seed=42` ve `--mode dynamic` parametreleriyle otomatik olarak başlatır.

### Erişim Adresleri ve Servis Portları

| Servis | Container Adı | Adres / Port | Kimlik Bilgisi |
| :--- | :--- | :--- | :--- |
| **Grafana** | `traffic-grafana` | `http://localhost:3000` | `admin` / `admin` |
| **Spark Master UI** | `traffic-spark-master` | `http://localhost:8080` | - |
| **Spark Master RPC** | `traffic-spark-master` | `localhost:7077` | - |
| **ClickHouse HTTP** | `traffic-clickhouse` | `http://localhost:8123` (`traffic_db`) | `default` / `traffic_pass` |
| **ClickHouse Native** | `traffic-clickhouse` | `localhost:9000` | `default` / `traffic_pass` |
| **Apache Kafka (External)** | `traffic-kafka` | `localhost:9094` (Docker içi: `kafka:9092`) | - |

### Durdurma

```bash
docker compose down
```

---

## Proje Klasör Yapısı

```text
.
├── docker-compose.yml                  # 7 servisli Docker Compose orkestrasyonu
├── Dockerfile.sumo                     # SUMO + TraCI + Python simülasyon köprüsü imajı
├── requirements.txt                    # Yerel Python bağımlılıkları
├── sim_bridge.py                       # TraCI <-> Kafka/ClickHouse köprüsü
├── run_baseline.py                     # Sabit planlı (dengeli) baseline koşu betiği
├── run_experiments.py                  # Sabit ve adaptif deney koşularını çalıştıran betik
├── analyze_results.py                  # experiment_results.csv -> summary CSV/JSON üretici
├── generate_charts.py                  # results/charts/*.png ve results/graphs/*.svg üretici
├── dashboard.py                        # Yerel HTTP canlı izleme yardımcı arayüzü (ClickHouse :8123)
├── shared/
│   └── params.json                     # Ortak koridor, Kafka, eşik ve mesaj şeması sözleşmesi
├── data-pipeline/
│   ├── streaming_job.py                # Spark Structured Streaming analiz ve eşik karar servisi
│   └── test_core.py                    # Temel mantık testleri
├── clickhouse/
│   └── init.sql                        # traffic_db veritabanı ve tablo şemaları
├── grafana/
│   ├── dashboards/traffic_lights.json  # Hazır Grafana pano tanımı
│   └── provisioning/
│       ├── dashboards/dashboards.yml   # Otomatik pano yükleme ayarı
│       └── datasources/clickhouse.yml  # ClickHouse veri kaynağı tanımı
├── grafana_screenshoots/               # Kayıtlı canlı Grafana ekran görüntüleri
├── sumo/
│   └── gebze_cd/                       # Aktif Gebze Caddesi koridoru
│       ├── map.osm                     # Ham OpenStreetMap harita verisi
│       ├── koridor.net.xml             # Derlenmiş SUMO yol ağı (TLS_1, TLS_2, TLS_3)
│       ├── koridor.sumocfg             # SUMO yapılandırma dosyası (0–3600 sn)
│       ├── tls_plans.add.xml           # Alternatif TLS planları (dengeli, ana_cadde, yan_yol)
│       ├── plan_uret.py                # tls_plans.add.xml üretici betik
│       ├── senaryo_orta.rou.xml        # Orta yoğunluklu trafik senaryosu
│       ├── senaryo_ana_cadde_yogunluk_artisi.rou.xml  # Ana cadde yoğunluk artışı senaryosu
│       ├── senaryo_yanyol_yogunluk.rou.xml            # Yan yol yoğunluk senaryosu
│       └── kurallar.md                 # SUMO yol ağı geliştirme kuralları
└── results/
    ├── experiment_manifest.json        # Deney protokolü ve rota SHA-256 doğrulama özetleri
    ├── experiment_results.csv          # Ham koşu bazlı metrikler
    ├── experiment_summary.csv          # Senaryo x mod bazlı ortalama/medyan/std/CI95 özeti
    ├── experiment_summary.json         # Özet ve yüzde değişim karşılaştırmalarının JSON hali
    ├── baseline_results.csv            # Baseline koşu çıktıları
    ├── charts/                         # Raporlama PNG grafikleri (4 adet)
    ├── graphs/                         # Detaylı SVG metrik grafikleri (6 adet)
    └── tripinfo/                       # SUMO tripinfo XML çıktıları
```

### ClickHouse Veritabanı Tabloları ([clickhouse/init.sql](clickhouse/init.sql))

* `traffic_db.raw_telemetry`: Kenar bazlı ham simülasyon telemetrisi
* `traffic_db.windowed_metrics`: Spark tarafından üretilen kayan pencere ortalamaları
* `traffic_db.signal_commands`: Üretilen sinyal planı değişiklik komutları ve karar gecikmeleri
* `traffic_db.command_applications`: TraCI tarafında uygulanan komutların uçtan uca gecikme kayıtları
* `traffic_db.simulation_runs`: Koşu bazlı özet performans metrikleri
* `traffic_db.pipeline_metrics`: Akış hattı işleme süresi, kayıt/sn ve süreklilik ölçümleri

---

## Deneyler, Sonuçlar ve Grafikler

### Deney Tasarımı (18 Koşuluk Protokol)

[results/experiment_manifest.json](results/experiment_manifest.json) dosyasına göre adil karşılaştırma protokolü **18 koşu** üzerinden tanımlanmıştır (**3 senaryo × 3 seed × 2 mod**):

* **Koridor:** `gebze_cd` (`TLS_1`, `TLS_2`, `TLS_3`)
* **Senaryolar:**
  * `senaryo_orta.rou.xml`
  * `senaryo_ana_cadde_yogunluk_artisi.rou.xml`
  * `senaryo_yanyol_yogunluk.rou.xml`
* **Tohum Değerleri (Seeds):** `42`, `100`, `2026`
* **Modlar:** Sabit kontrol (`baseline`, `dengeli` plan) ve eşik tabanlı adaptif kontrol (`dynamic`, `threshold_adaptive`)
* **Süre / Isınma (Warmup):** `duration_sec=3600`, `warmup_sec=300` (ölçüm aralığı: `300–3600 s`)

Üretilen sonuç dosyaları:
* [results/experiment_results.csv](results/experiment_results.csv): Koşu bazlı ham çıktıları içerir (dosyada 9 `baseline` ve `senaryo_yanyol_yogunluk` `seed=42` için ek bir tekrar koşu dâhil toplam 10 `dynamic` satır bulunur).
* [results/experiment_summary.csv](results/experiment_summary.csv) ve [results/experiment_summary.json](results/experiment_summary.json): Her `(scenario, mode)` grubu için `run_count=3` üzerinden hesaplanan ortalama, medyan, standart sapma (`std`), %95 güven aralığı (`ci95`) ve yüzde değişim karşılaştırmalarını içerir.

### Özet Karşılaştırma Tablosu ([results/experiment_summary.csv](results/experiment_summary.csv))

Aşağıdaki değerler doğrudan [results/experiment_summary.csv](results/experiment_summary.csv) ve [results/experiment_summary.json](results/experiment_summary.json) dosyalarından alınmıştır (negatif yüzde değişim bekleme/kuyruk/seyahat/dur-kalk metriklerinde **iyileşme**, pozitif yüzde değişim **artış** anlamına gelir; `teleport_count` tüm koşullarda `0.0`'dır):

| Senaryo | Mod | Ort. Bekleme (sn) | Ağırlıklı Bekleme (sn) | Ort. Seyahat Süresi (sn) | Tamamlanan Araç | Throughput (araç/sa) | Ort. Kuyruk (m) | Ort. Dur-Kalk | Uygulanan Komut |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`senaryo_orta`** | `baseline` | 11.611 | 16.228 | 227.292 | 1201.000 | 1310.182 | 9.684 | 3.924 | 0.000 |
| **`senaryo_orta`** | `dynamic` | 11.611 (%0.00) | 16.228 (%0.00) | 227.292 (%0.00) | 1201.000 (%0.00) | 1310.182 (%0.00) | 9.684 (%0.00) | 3.924 (%0.00) | 0.000 |
| **`senaryo_yanyol_yogunluk`** | `baseline` | 15.921 | 21.069 | 331.657 | 1240.667 | 1353.455 | 11.028 | 5.053 | 0.000 |
| **`senaryo_yanyol_yogunluk`** | `dynamic` | 15.650 (%-1.70) | 20.751 (%-1.51) | 312.938 (%-5.64) | 1304.333 (%+5.13) | 1422.909 (%+5.13) | 10.592 (%-3.95) | 4.513 (%-10.69) | 1.333 |
| **`senaryo_ana_cadde_yogunluk_artisi`** | `baseline` | 14.565 | 16.988 | 355.315 | 1448.333 | 1580.000 | 17.228 | 6.263 | 0.000 |
| **`senaryo_ana_cadde_yogunluk_artisi`** | `dynamic` | 16.335 (%+12.15) | 20.006 (%+17.77) | 414.237 (%+16.58) | 1450.000 (%+0.12) | 1581.818 (%+0.12) | 22.396 (%+30.00) | 10.808 (%+72.57) | 6.333 |

* **Orta yoğunluk (`senaryo_orta`):** Yoğunluk eşikleri aşılmadığı için komut üretilmemiş (`0.0`), sabit ve dinamik sonuçlar birebir aynı kalmıştır.
* **Yan yol yoğunluğu (`senaryo_yanyol_yogunluk`):** Adaptif kontrol tüm temel metriklerde iyileşme sağlamış; ortalama bekleme **%-1.70**, seyahat süresi **%-5.64**, ortalama kuyruk uzunluğu **%-3.95**, dur-kalk sayısı **%-10.69** azalırken tamamlanan araç sayısı ve akış kapasitesi **%+5.13** artmıştır (ort. uçtan uca hat gecikmesi: `3737.667 ms`).
* **Ana cadde yoğunluk artışı (`senaryo_ana_cadde_yogunluk_artisi`):** `6.333` ortalama plan değişikliği ile tamamlanan araç sayısı **%+0.12** artmış, ancak sık plan geçişleri nedeniyle bekleme süresi **%+12.15**, kuyruk uzunluğu **%+30.00** ve dur-kalk sayısı **%+72.57** artış göstermiştir (ort. uçtan uca hat gecikmesi: `3054.817 ms`).

### Analiz Grafikleri

![Sabit vs Dinamik Ortalama Bekleme Süresi](results/charts/01_sabit_vs_dinamik_ortalama_bekleme.png)

![Sabit vs Dinamik Ortalama Kuyruk Uzunluğu](results/charts/02_sabit_vs_dinamik_ortalama_kuyruk_uzunlugu.png)

![Gebze Caddesi Koridor Bazlı Bekleme Süresi](results/charts/03_gebze_cd_koridor_bazli_bekleme.png)

![Senaryo Bazlı Yüzde İyileşme](results/charts/04_senaryo_bazli_yuzde_iyilesme.png)

### Canlı İzleme (Grafana Dashboard)

Depoda kayıtlı canlı Grafana ekran görüntüleri ([grafana_screenshoots/](grafana_screenshoots/)):

![Grafana Genel Dashboard](grafana_screenshoots/grafana_dashboard.png)

![Canlı Kavşak Durumu](grafana_screenshoots/canli_kavsak_durumu.png)

![Kuyruk ve Bekleme Süresi Grafiği](grafana_screenshoots/kuyruk_ve_bekleme_sure_grafik.png)

![Canlı Durum Bilgisi SQL Sorgusu](grafana_screenshoots/canli_durum_bilgisi_sql_sorgusu.png)

---

## Veri Kaynakları ve Üçüncü Taraf Kütüphaneler

### Veri Kaynakları ve Araçlar
* **OpenStreetMap (OSM):** Gebze Caddesi koridoruna ait ham yol ağı verisi ([sumo/gebze_cd/map.osm](sumo/gebze_cd/map.osm)).
* **Eclipse SUMO (`eclipse-sumo`, `traci`, `sumolib`):** Ağ dönüşümü, mikroskobik trafik simülasyonu, rota üretimi ve canlı sinyal kontrol arayüzü.

### Python ve Veri Akışı Kütüphaneleri ([requirements.txt](requirements.txt) & [Dockerfile.sumo](Dockerfile.sumo))
* `kafka-python-ng==2.2.3` — Apache Kafka producer/consumer istemcisi
* `clickhouse-connect==0.8.6` — ClickHouse Python istemcisi
* `pyspark==3.5.3` — Apache Spark Structured Streaming Python API'si
* `matplotlib==3.11.2` — Deney karşılaştırma grafiklerinin üretimi
* `eclipse-sumo`, `traci`, `sumolib` — Docker içi simülasyon ve kontrol kütüphaneleri
* `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3` — Spark ↔ Kafka bağlantı paketi
* `grafana-clickhouse-datasource` — Grafana ↔ ClickHouse veri kaynağı eklentisi
