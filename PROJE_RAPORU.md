# Traffic Lights Sync - Kapsamlı Proje Raporu

**Rapor tarihi:** 15 Aralık 2026  
**Repo:** `Fe4ry/traffic_lights_sync`  
**Dal:** `f`  
**Güncel commit:** `a45c607`  
**Dal durumu:** `origin/f` üzerinde 3 commit önde  
**Çalışma ağacı:** Temiz

## 1. Yönetici Özeti

Bu proje, SUMO trafik simülasyonundan alınan kavşak telemetrilerini Kafka üzerinden taşıyıp ClickHouse'ta saklamayı ve dinamik trafik ışığı planı değişikliklerini simülasyona geri göndermeyi hedefleyen bir veri akışı prototipidir. Ayrıca Gebze Çayırova koridoru için üç yoğunluk senaryosunda baseline ölçümleri üretiyor.

Projenin mevcut hali:

- SUMO ağları ve trafik senaryoları hazır.
- TraCI-Kafka köprüsü kodlanmış.
- Kafka ve ClickHouse servisleri Docker Compose ile tanımlanmış.
- Baseline çalıştırıcı ve 9 adet ölçüm sonucu mevcut.
- Spark servisleri ayağa kalkacak şekilde tanımlanmış ancak gerçek Spark iş akışı henüz eklenmemiş.
- Dinamik karar motoru, pencereleme/aggregation katmanı ve komutların ClickHouse'a yazılması henüz uygulanmamış.
- README yalnızca proje adını içeriyor; kurulum ve çalıştırma talimatları eksik.

## 2. Sistem Mimarisi

```text
SUMO / TraCI
    |
    | edge bazlı telemetri
    v
sim_bridge.py
    |
    +------------------------------+
    |                              |
    v                              v
Kafka: traffic-raw-events   Kafka: traffic-signal-commands
    |                              ^
    v                              |
ClickHouse: raw_telemetry   (gelecek karar motoru)
                                    |
                        sim_bridge.py komutu uygular

Spark master/worker
    - Tanımlı fakat uygulama kodu yok

ClickHouse tabloları
    - raw_telemetry: kullanılan
    - windowed_metrics: henüz kullanılmıyor
    - signal_commands: henüz kullanılmıyor
```

## 3. Veri Akışı ve Bileşenler

### 3.1 Simülasyon katmanı

[`shared/params.json`](shared/params.json) aktif koridoru, Kafka topic'lerini, simülasyon sürelerini, seed'leri, senaryoları, trafik ışığı kimliklerini ve ölçüm eşiklerini tek merkezden tanımlar.

[`sim_bridge.py`](sim_bridge.py):

- SUMO'yu TraCI üzerinden başlatır.
- `baseline` veya `dynamic` çalışma modu seçer.
- Her adımda veya yapılandırılmış aralıkta edge telemetrisi toplar.
- Araç sayısı, duran araç sayısı, ortalama hız ve bekleme süresi üretir.
- Telemetriyi Kafka'ya gönderir.
- Dynamic modda sinyal planı komutlarını dinler.
- Geçerli koridor, trafik ışığı ve program kimliklerini kontrol eder.
- Aynı `command_id` ile gelen komutu tekrar uygulamaz.
- Simülasyon sonunda toplam olay, uygulanan komut ve ortalama bekleme özetini yazdırır.

[`run_baseline.py`](run_baseline.py):

- Aktif koridoru `params.json` üzerinden seçer.
- Tüm senaryo ve seed kombinasyonlarını çalıştırır.
- Tüm trafik ışıklarını `baseline_program` değerine ayarlar.
- Warm-up süresini ölçümlere dahil etmez.
- Sonuçları [`results/baseline_results.csv`](results/baseline_results.csv) dosyasına yazar.

### 3.2 Mesajlaşma katmanı

[`docker-compose.yml`](docker-compose.yml) Apache Kafka 3.7.1'i tek düğümlü KRaft modunda çalıştırır:

- Host bağlantısı: `localhost:9094`
- Container içi bağlantı: `kafka:9092`
- Telemetri topic'i: `traffic-raw-events`
- Komut topic'i: `traffic-signal-commands`
- Topic otomatik oluşturma açık.
- Kafka verisi kalıcı volume'da tutuluyor.

### 3.3 Depolama katmanı

[`clickhouse/init.sql`](clickhouse/init.sql) `traffic_db` veritabanını ve üç tabloyu oluşturur:

| Tablo | Amaç | Güncel kullanım |
|---|---|---|
| `raw_telemetry` | Edge bazlı araç, hız, bekleme ve sinyal programı verisi | `test_core.py` tarafından yazılıyor; `sim_bridge.py` doğrudan yazmıyor |
| `windowed_metrics` | Spark pencereleme sonuçları | Henüz kullanılmıyor |
| `signal_commands` | Karar komutları ve gecikme ölçümü | Henüz kullanılmıyor |

ClickHouse:

- Host portları: `8123` ve `9000`
- Veritabanı: `traffic_db`
- Kullanıcı: `default`
- Şifre: `traffic_pass`
- Veriler `clickhouse_data` volume'unda tutuluyor.

### 3.4 İşleme katmanı

Docker Compose'ta Spark 3.5.3 master ve worker tanımlıdır:

- Master UI: `http://localhost:8080`
- Master bağlantısı: `spark://spark-master:7077`
- Worker kaynakları: 2 GB RAM, 2 CPU
- `data-pipeline` ve `shared` dizinleri container'a mount edilir.

Ancak repository'de Spark Streaming/DataFrame işini gerçekleştiren bir uygulama yoktur. Bu nedenle pencereleme, eşik değerlendirmesi ve komut üretimi henüz çalışmıyor.

## 4. Dosya Bazında Açıklamalar

### 4.1 Kök dosyaları

| Dosya | İşlev | Bağımlılıklar / Notlar |
|---|---|---|
| [`README.md`](README.md) | Proje başlığı | Yalnızca `# traffic_lights_sync`; kurulum, mimari ve kullanım eksik |
| [`docker-compose.yml`](docker-compose.yml) | Kafka, ClickHouse, Spark servislerini tanımlar | Docker Compose ile çalıştırılır |
| [`requirements.txt`](requirements.txt) | Python paket bağımlılıklarını tanımlar | Kafka, ClickHouse ve PySpark paketlerini içerir; `traci` dahil değildir |
| [`run_baseline.py`](run_baseline.py) | Baseline simülasyonlarını çalıştırır | `traci`, `sim_bridge.py`, `shared/params.json` |
| [`sim_bridge.py`](sim_bridge.py) | TraCI-Kafka köprüsü | `traci`, `kafka-python-ng`, `params.json` |
| [`PROJE_RAPORU.md`](PROJE_RAPORU.md) | Bu rapor | Gemini'ye aktarılmak üzere hazırlanmıştır |
| [`.gitignore`](.gitignore) | Simülasyon çıktıları, loglar, Python cache ve gizli dosyaları hariç tutar | `.env` ve `.vscode` dahil edilmez |
| [`.gitattributes`](.gitattributes) | Metin dosyalarında LF satır sonu kullanır | Çapraz platform tutarlılığı sağlar |
| [`.env`](.env) | Yerel ortam dosyası | Git tarafından ignore edilir; içeriği raporda paylaşılmamıştır |
| [`.vscode/settings.json`](.vscode/settings.json) | Python terminalinin `.env` dosyasını kullanmasını sağlar | Yerel, ignore edilmiş VS Code ayarı |

### 4.2 Ortak konfigürasyon

| Dosya | İşlev |
|---|---|
| [`shared/params.json`](shared/params.json) | Aktif koridor, Kafka topic'leri, simülasyon parametreleri, koridor edge eşlemeleri, karar eşikleri ve örnek mesaj şemaları |

Önemli ayarlar:

- Aktif koridor: `gebze_cd`
- Simülasyon süresi: 3600 saniye
- Warm-up: 300 saniye
- Seed'ler: `42`, `100`, `2026`
- Senaryolar: düşük, orta, yoğun
- Publish aralığı: her 1 simülasyon adımı
- Programlar: `dengeli`, `ana_cadde`, `yan_yol`
- Pencere: 15 saniye
- Kaydırma: 5 saniye
- Ardışık pencere gereksinimi: 2
- Minimum plan tutma süresi: 45 saniye

### 4.3 Veri pipeline

| Dosya | İşlev | Durum |
|---|---|---|
| [`data-pipeline/test_core.py`](data-pipeline/test_core.py) | Kafka'ya test mesajı gönderir, geri okur ve ClickHouse'a ekler | Çalıştırılabilir entegrasyon denemesi; pytest/test framework değildir |

Bu dosya, `raw_telemetry` sütunlarıyla birebir anahtarlar kullanan tek örnek kayıt üretir. Kafka'dan mesajı geri okuyup ClickHouse'a kaydeder ve toplam satır sayısını gösterir.

### 4.4 ClickHouse

| Dosya | İşlev |
|---|---|
| [`clickhouse/init.sql`](clickhouse/init.sql) | Veritabanı ve telemetri, pencereleme ve komut tablolarını oluşturur |

### 4.5 Gebze Çayırova koridoru

| Dosya | İşlev |
|---|---|
| [`sumo/gebze_cd/koridor.net.xml`](sumo/gebze_cd/koridor.net.xml) | Gerçek SUMO ağ dosyası; 190 edge, 67 junction ve 3 trafik ışığı içerir |
| [`sumo/gebze_cd/koridor.sumocfg`](sumo/gebze_cd/koridor.sumocfg) | Ağ, orta yoğunluk rota ve sinyal planlarını bağlayan SUMO yapılandırması |
| [`sumo/gebze_cd/map.osm`](sumo/gebze_cd/map.osm) | OSM kaynak harita verisi; yaklaşık 937 KB |
| [`sumo/gebze_cd/tls_plans.add.xml`](sumo/gebze_cd/tls_plans.add.xml) | `TLS_1`, `TLS_2`, `TLS_3` için üç programın faz tanımları |
| [`sumo/gebze_cd/plan_uret.py`](sumo/gebze_cd/plan_uret.py) | Ağdaki trafik ışıklarından plan dosyasını otomatik üretir |
| [`sumo/gebze_cd/kurallar.md`](sumo/gebze_cd/kurallar.md) | SUMO ağ geliştirme, netconvert ve OSM dönüştürme kuralları |
| [`sumo/gebze_cd/senaryo_dusuk.rou.xml`](sumo/gebze_cd/senaryo_dusuk.rou.xml) | 1.200 araçlık düşük yoğunluk senaryosu |
| [`sumo/gebze_cd/senaryo_orta.rou.xml`](sumo/gebze_cd/senaryo_orta.rou.xml) | 2.400 araçlık orta yoğunluk senaryosu |
| [`sumo/gebze_cd/senaryo_yogun.rou.xml`](sumo/gebze_cd/senaryo_yogun.rou.xml) | 5.143 araçlık yoğunluk senaryosu |

Gebze senaryoları SUMO `randomTrips.py` ve `duarouter` ile üretilmiş; düşük/orta/yogun senaryolarındaki araç çıkış periyotları sırasıyla 3.0, 1.5 ve 0.7 saniye olarak belirtilmiş.

### 4.6 İzmit Çarşı koridoru

| Dosya | İşlev |
|---|---|
| [`sumo/izmit_carsi_e5/nodes.nod.xml`](sumo/izmit_carsi_e5/nodes.nod.xml) | 15 düğümlü modüler ağ kaynak dosyası |
| [`sumo/izmit_carsi_e5/edges.edg.xml`](sumo/izmit_carsi_e5/edges.edg.xml) | Ana yol ve yan yol edge tanımları |
| [`sumo/izmit_carsi_e5/connections.con.xml`](sumo/izmit_carsi_e5/connections.con.xml) | Kavşak içi şerit bağlantıları |
| [`sumo/izmit_carsi_e5/ag.net.xml`](sumo/izmit_carsi_e5/ag.net.xml) | Derlenmiş SUMO ağı; 50 edge, 18 junction ve 6 trafik ışığı |
| [`sumo/izmit_carsi_e5/routes.rou.xml`](sumo/izmit_carsi_e5/routes.rou.xml) | 11 rota ve 11 akış tanımı |
| [`sumo/izmit_carsi_e5/sumo.sumocfg`](sumo/izmit_carsi_e5/sumo.sumocfg) | Ağ, rota ve sinyal planlarını bağlayan yapılandırma |
| [`sumo/izmit_carsi_e5/tls_plans.add.xml`](sumo/izmit_carsi_e5/tls_plans.add.xml) | Altı trafik ışığı için dengeli, ana cadde ve yan yol programları |
| [`sumo/izmit_carsi_e5/senaryo_dusuk.rou.xml`](sumo/izmit_carsi_e5/senaryo_dusuk.rou.xml) | Düşük yoğunluk akış senaryosu |
| [`sumo/izmit_carsi_e5/senaryo_orta.rou.xml`](sumo/izmit_carsi_e5/senaryo_orta.rou.xml) | Orta yoğunluk akış senaryosu |
| [`sumo/izmit_carsi_e5/senaryo_yogun.rou.xml`](sumo/izmit_carsi_e5/senaryo_yogun.rou.xml) | Yoğunluk akış senaryosu |

İzmit senaryoları `routes.rou.xml` ile aynı 11 rota yapısını kullanır; yoğunluk farklılığı flow periyotlarında belirginleşir.

## 5. Baseline Sonuçları

[`results/baseline_results.csv`](results/baseline_results.csv) dosyasındaki 9 ölçüm:

| Senaryo | Seed | Ortalama bekleme (s) | Ortalama hız (m/s) | Ortalama duran araç |
|---|---:|---:|---:|---:|
| Düşük | 42 | 14.630 | 11.425 | 1.929 |
| Düşük | 100 | 14.287 | 11.606 | 1.882 |
| Düşük | 2026 | 14.271 | 11.515 | 1.923 |
| Orta | 42 | 105.630 | 2.153 | 12.562 |
| Orta | 100 | 55.415 | 3.323 | 9.509 |
| Orta | 2026 | 69.787 | 3.422 | 9.925 |
| Yoğun | 42 | 117.144 | 0.981 | 15.665 |
| Yoğun | 100 | 135.935 | 0.946 | 15.451 |
| Yoğun | 2026 | 129.101 | 0.935 | 16.148 |

Sonuçlara göre yoğunluk arttıkça bekleme ve duran araç sayısı artarken ortalama hız düşüyor. Orta yoğunlukta seed'e bağlı sonuçlar arasında büyük fark var; bu nedenle istatistiksel karşılaştırma için ek tekrar ve güven aralığı gerekebilir.

## 6. Sinyal Planları

Her iki koridorda da üç plan vardır:

- `dengeli`: ana ve yan yol süreleri dengeli.
- `ana_cadde`: ana yol için daha uzun yeşil süre.
- `yan_yol`: yan yol için daha uzun yeşil süre.

Gebze planları [`plan_uret.py`](sumo/gebze_cd/plan_uret.py) tarafından ağdaki mevcut faz durumlarına göre üretilir. İzmit planları elle tanımlanmıştır.

Dinamik modun plan değiştirebilmesi için Kafka komutunun:

- Geçerli `corridor_id`
- Geçerli `tls_id`
- Geçerli `target_program`
- Benzersiz `command_id`

alanlarını taşıması gerekir.

## 7. Doğrulama Sonuçları

Yapılan kontroller:

- 14 XML dosyası `ElementTree` ile ayrıştırıldı; tümü geçerli XML.
- `run_baseline.py`, `sim_bridge.py`, `test_core.py` ve `plan_uret.py` Python sözdizimi kontrolünden geçti.
- `docker compose config --quiet` başarılı oldu.
- Gebze SUMO yapılandırması 1 saniyelik çalıştırmayla açıldı.
- İzmit SUMO yapılandırması 1 saniyelik çalıştırmayla açıldı.
- `git diff --check` temiz.
- Çalışma ağacı temiz; yalnızca ignore edilmiş yerel `.env` ve `.vscode` dosyaları bulunuyor.

## 8. Eksikler, Riskler ve Düzeltmeler

### 8.1 Kritik eksikler

1. **Spark uygulaması yok.** `windowed_metrics` tablosu ve karar eşikleri tanımlı olsa da bunları kullanan kod yok.
2. **Karar motoru yok.** Eşik aşımı, ardışık pencere ve minimum plan tutma mantığı uygulanmamış.
3. **Komutların ClickHouse'a yazılması yok.** `signal_commands` tablosu hazır fakat üretici kodu yok.
4. **End-to-end otomatik test yok.** `test_core.py` bir test suite'i değil, manuel entegrasyon betiğidir.
5. **README eksik.** Kurulum, servis başlatma, bağımlılık, SUMO kurulumu ve çalıştırma komutları yok.

### 8.2 Kod ve veri uyumsuzlukları

- `shared/params.json` örnek telemetri şemasında `event_timestamp_ms` kullanıyor; gerçek payload ve ClickHouse sütunu `event_timestamp` kullanıyor.
- `test_core.py` Kafka'dan okuduğu JSON'u `event_timestamp` alanını `datetime`'a dönüştürerek ClickHouse'a yazıyor. `sim_bridge.py` doğrudan ClickHouse'a yazmıyor.
- `requirements.txt` içinde SUMO TraCI paketi bulunmuyor. TraCI'nin sistemdeki SUMO kurulumundan erişilebilir olması bekleniyor.
- Spark image'ına Kafka veya ClickHouse connector'ları eklenmemiş; gerçek Spark işinin çalışması için ek paketler/bağımlılıklar gerekir.
- Docker Compose'ta healthcheck yok; servislerin hazır olmasını bekleyen başlangıç sırası yok.
- Varsayılan ClickHouse şifresi compose dosyasına açık yazılmış; geliştirme ortamı için kabul edilebilir olsa da üretimde secret yönetimi gerekir.

### 8.3 Operasyonel riskler

- `sim_bridge.py` Kafka bağlantısının kurulmasını doğrulayan bir retry/backoff mekanizması içermiyor.
- Kafka komutlarının `command_id`'si memory içindeki `seen_commands` set'iyle takip ediliyor; process yeniden başladığında tekrar uygulanabilir.
- `sim_bridge.py` birden fazla edge için aynı `event_id` formatını kullanıyor; TLS, edge ve simülasyon zamanı kombinasyonu sayesinde tekil fakat farklı run'ları ayıran bir run ID yok.
- Baseline ölçümleri yalnızca `gebze_cd` aktif koridoruyla üretiliyor; İzmit koridoru için baseline çalıştırma yolu yok.
- SUMO araçları ve route dosyaları büyük; sonuçların tekrarlanabilirliği seed'lerle yönetiliyor fakat yoğunluk senaryolarının üretim komutları repository'de tutulmamış.

## 9. Önerilen Geliştirme Sırası

1. Spark Streaming uygulamasını ekleyip 15 saniyelik pencere / 5 saniyelik kaydırma hesaplamalarını çalıştır.
2. Araç sayısı/şerit, duran araç/şerit ve bekleme eşiklerini değerlendiren karar motorunu uygula.
3. Ardışık pencere ve minimum plan tutma kuralını ekle.
4. Komutları Kafka'ya yayınla ve `signal_commands` tablosuna yaz.
5. `sim_bridge.py` ile ClickHouse sink'i arasında run kimliği ve idempotency kurallarını standardize et.
6. `README.md`'yi kurulum, başlatma, çalıştırma, test ve kapatma komutlarıyla doldur.
7. `test_core.py`'yi gerçek pytest entegrasyon testlerine dönüştür; Docker servisleri için healthcheck ekle.
8. `event_timestamp_ms` / `event_timestamp` alan adlarını tek şemada birleştir.
9. İzmit koridoru için baseline çalıştırma desteği ekle.
10. Üretim ortamı için secret yönetimi ve Kafka/ClickHouse erişim kontrolü uygula.

## 10. Temel Çalıştırma Komutları

```powershell
# Altyapıyı başlat
docker compose up -d

# Gebze baseline çalıştır
python run_baseline.py

# Kafka ile dinamik köprü
python sim_bridge.py --corridor gebze_cd --scenario senaryo_orta.rou.xml --seed 42 --mode dynamic

# Kafka olmadan yerel doğrulama
python sim_bridge.py --corridor gebze_cd --scenario senaryo_orta.rou.xml --seed 42 --mode baseline --no-kafka

# Kafka/ClickHouse entegrasyon denemesi
python data-pipeline/test_core.py

# SUMO yapılandırmalarını doğrula
sumo -c sumo/gebze_cd/koridor.sumocfg --end 1 --no-step-log true
sumo -c sumo/izmit_carsi_e5/sumo.sumocfg --end 1 --no-step-log true

# Docker yapılandırmasını doğrula
docker compose config --quiet
```