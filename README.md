# Traffic Lights Sync

SUMO/TraCI, Apache Kafka, PySpark Structured Streaming ve ClickHouse kullanarak trafik ışıklarını adaptif biçimde yöneten araştırma prototipi.

## Gereksinimler

- Windows 10/11 veya Linux
- Docker Desktop ve Docker Compose
- Python 3.10 veya üzeri
- SUMO 1.20 veya uyumlu sürüm
- En az 4 GB RAM (önerilen 8 GB)

SUMO kurulumundan sonra `sumo` ve `sumo-gui` komutlarının terminalden erişilebilir olduğundan emin olun.

## 1. Depoyu Klonlama

```powershell
git clone https://github.com/Fe4ry/traffic_lights_sync.git
cd traffic_lights_sync
```

## 2. Python Ortamı

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

## 3. SUMO Ortamı

Windows PowerShell'de `SUMO_HOME` sistem değişkenini kurulum klasörüne ayarlayın:

```powershell
$env:SUMO_HOME="C:\Program Files (x86)\Eclipse\Sumo"
$env:PATH="$env:SUMO_HOME\bin;$env:PATH"
```

Kalıcı ayar için SUMO kurulumunun `bin` klasörünü Windows PATH değişkenine ekleyin.

Gebze yapılandırmasını doğrulamak için:

```powershell
sumo -c sumo\gebze_cd\koridor.sumocfg --end 1 --no-step-log true
```

## 4. Docker Altyapısını Başlatma

```powershell
docker compose up -d
docker compose ps
```

Servisler:

| Servis | Adres |
|---|---|
| Kafka dış portu | `localhost:9094` |
| ClickHouse HTTP | `http://localhost:8123` |
| Spark Master | `http://localhost:8080` |
| Dashboard | `http://localhost:8088` |
| Grafana | `http://localhost:3000` |

İlk açılışta Spark uygulaması Kafka ve ClickHouse için gerekli Python paketini kurar. Spark loglarını izlemek için:

```powershell
docker compose logs -f spark-app
```

Grafana otomatik olarak Compose ile açılır ve `grafana-clickhouse-datasource` eklentisini kurar. Provisioning dosyaları:

- `grafana/provisioning/datasources/clickhouse.yml`
- `grafana/provisioning/dashboards/dashboards.yml`
- `grafana/dashboards/traffic_lights.json`

Başladıktan sonra tarayıcıdan `http://localhost:3000` adresini açın:

- Kullanıcı: `admin`
- Şifre: `admin`

Grafana, `Traffic Lights Live Dashboard` adlı otomatik dashboard'u yükler. Mevcut `dashboard.py` alternatif dashboard olarak korunur ve `http://localhost:8088` adresinde çalışmaya devam eder.

İstendiğinde tüm servisleri kapatmak için:

```powershell
docker compose down
```

Kalıcı verileri de silmek için yalnızca açıkça onaylı temizleme yapın:

```powershell
docker compose down -v
```

## 5. Bağlantı Testleri

Kafka ve ClickHouse bağlantısını test etmek için:

```powershell
python data-pipeline\test_core.py
```

Dashboard'u ayrıca başlatın:

```powershell
python dashboard.py
```

Tarayıcıdan `http://localhost:8088` adresini açın.

## 6. Baseline ve Dinamik Deneyler

Tüm sabit ve adaptif koşuları çalıştırmak için:

```powershell
python run_experiments.py
```

Bu komut:

- 3 senaryo,
- 3 seed (`42`, `100`, `2026`),
- Sabit `dengeli` ve dinamik adaptif kontrol

için toplam 18 koşuyu çalıştırır.

Yalnızca sabit plan deneyleri:

```powershell
python run_baseline.py
python run_baseline.py --plan dengeli
python run_baseline.py --plan ana_cadde
python run_baseline.py --plan yan_yol
```

Belirli bir dinamik koşu:

```powershell
python sim_bridge.py --corridor gebze_cd --scenario senaryo_orta.rou.xml --seed 42 --mode dynamic
```

Kafka kullanılmadan yerel test:

```powershell
python sim_bridge.py --corridor gebze_cd --scenario senaryo_orta.rou.xml --seed 42 --mode baseline --no-kafka
```

SUMO GUI ile çalıştırmak için:

```powershell
python sim_bridge.py --corridor gebze_cd --scenario senaryo_orta.rou.xml --seed 42 --mode dynamic --gui
```

## 7. Analiz Çıktıları

Deney özetlerini yeniden hesaplamak için:

```powershell
python analyze_results.py
```

Çıktılar:

- `results/experiment_results.csv`
- `results/experiment_summary.csv`
- `results/experiment_summary.json`
- `results/experiment_manifest.json`
- `results/tripinfo/*.xml`

Karşılaştırmalı SVG grafikleri üretmek için:

```powershell
python generate_charts.py
```

Grafikler `results/graphs/*.svg` altına yazılır.

## 8. Kod ve SUMO Doğrulaması

```powershell
python -m compileall -q run_baseline.py sim_bridge.py analyze_results.py run_experiments.py dashboard.py data-pipeline sumo\gebze_cd\plan_uret.py
docker compose config --quiet
sumo -c sumo\gebze_cd\koridor.sumocfg --end 1 --no-step-log true
```

## 9. Ortak Parametreler

Koridor, seed, senaryo, topic, pencere, kaydırma, eşikler ve plan süreleri `shared/params.json` dosyasından okunur.

Aktif prototip ayarları:

- Aktif koridor: `gebze_cd`
- Simülasyon süresi: 3600 saniye
- Warm-up: 300 saniye
- Spark pencere: 15 saniye
- Spark kaydırma: 5 saniye
- Minimum plan tutma süresi: 90 saniye
- Maksimum öncelik süresi: 1200 saniye

## 10. Trafik Senaryoları

- `sumo/gebze_cd/senaryo_orta.rou.xml`
- `sumo/gebze_cd/senaryo_ana_cadde_yogunluk_artisi.rou.xml`
- `sumo/gebze_cd/senaryo_yanyol_yogunluk.rou.xml`

Trafik ışığı planları `sumo/gebze_cd/tls_plans.add.xml` dosyasından uygulanır.

## 11. Dashboard

Özel dashboard `dashboard.py` ile çalıştırılır. Trafik kontrol gereksinimleri için mevcut ekranda:

- Aktif koridor,
- Pipeline kayıt sayısı,
- Son veri kaydı,
- Uçtan uca gecikme,
- Kavşak telemetrisi,
- Kontrol değişiklikleri,
- Pipeline süreklilik bilgileri

bulunur.

Dashboard 5 saniyede bir ClickHouse API sorgularını yeniler.

## 12. Sorun Giderme

### Docker Desktop çalışmıyor

Docker Desktop uygulamasını açın ve Linux containers modunun hazır olmasını bekleyin.

### Kafka/Spark bağlanamıyor

```powershell
docker compose logs kafka
docker compose logs spark-app
docker compose restart kafka spark-app
```

### ClickHouse'a bağlanamıyor

```powershell
docker compose logs clickhouse
docker compose restart clickhouse
```

### SUMO bulunamıyor

`SUMO_HOME` ve `SUMO_HOME\bin` PATH ayarlarını kontrol edin.

## 13. Kısıtlar

- İzmit koridoru bu repository sürümünde bulunmamaktadır.
- 18 deney yalnızca 3 seed içerir.
- Canlı Docker e2e doğrulaması altyapının yerel olarak çalışır durumda olmasıyla yapılmalıdır.
- Grafana panel verileri, `grafana-clickhouse-datasource` eklentisi ve canlı Docker containerları ile doğrulanmalıdır.
- Mevcut `dashboard.py`, Grafana ile birlikte alternatif hafif HTTP dashboard olarak korunur.
