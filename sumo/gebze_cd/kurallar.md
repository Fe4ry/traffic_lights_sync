# SUMO Yol Ağı Geliştirme Kuralları

## 1. Dosya Yapısı ve Üretim Sırası
- Doğrudan `.net.xml` dosyası yazma veya elle düzenleme.
- Yol ağını her zaman modüler kaynak dosyalar halinde oluştur:
  1. `nodes.nod.xml`: Kavşak koordinatları (`x`, `y`) ve kavşak tipleri (`type="traffic_light"` veya `type="priority"`).
  2. `edges.edg.xml`: Yol segmentleri, başlangıç/bitiş düğümleri (`from`, `to`), şerit sayıları (`numLanes`) ve hız limitleri (`speed` - m/s cinsinden).
  3. `connections.con.xml` (Gerekirse): Kavşak içi özel şerit dönüş bağlantıları (`from`, `to`, `fromLane`, `toLane`).

## 2. Derleme ve Doğrulama
- Kaynak XML dosyalarını oluşturduktan veya güncelledikten sonra terminalde mutlaka şu komutu çalıştır:
  `netconvert --node-files=nodes.nod.xml --edge-files=edges.edg.xml --output-file=ag.net.xml`
  *(Eğer `connections.con.xml` dosyası varsa `--connection-files=connections.con.xml` parametresini de ekle.)*
- Eğer gerçek harita (`.osm`) kullanılıyorsa şu komutla dönüştür:
  `netconvert --osm-files=harita.osm --output-file=ag.net.xml --junctions.join --tls.guess --remove-edges.by-vclass pedestrian,bicycle`
- `netconvert` çıktısındaki tüm `Error` ve `Warning` mesajlarını oku; kopuk yol, keskin dönüş açısı veya eksik bağlantı uyarıları varsa kaynak XML dosyalarını düzeltip tekrar derle.

## 3. Trafik Akışı ve Görsel Kontrol
- Araç rotaları için `routes.rou.xml` dosyasını ayrı oluştur ve `sumo.sumocfg` yapılandırma dosyası ile tüm dosyaları birbirine bağla.
- Gebze senaryo seti için varsayılan `senaryo_orta.rou.xml` dosyasını koru. Zaman-değişkenli senaryolar `senaryo_ana_cadde_yogunluk_artisi.rou.xml` ve `senaryo_yanyol_yogunluk.rou.xml` olarak tutulur.
- Yeni senaryolarda `<flow>` öğelerini `begin` zamanına göre artan sırada düzenle.
- Derleme hatasız tamamlandığında kullanıcıya kontrol edebilmesi için terminalde `netedit ag.net.xml` komutunu çalıştırabileceğini bildir.


## 4. Harita İndirme ve Bölge Kısıtı
- Kesinlikle `osmWebWizard.py` kullanma veya tarayıcı arayüzü açma.
- Belirli bir yol veya bölge istendiğinde, o bölgenin enlem-boylam sınırlarını (`min_boylam,min_enlem,max_boylam,max_enlem`) belirle ve SUMO'nun komut satırı aracını çalıştır:
  `python "$SUMO_HOME/tools/osmGet.py" --bbox "min_boylam,min_enlem,max_boylam,max_enlem" -p bolge`
  *(Windows PowerShell için `$env:SUMO_HOME\tools\osmGet.py` yolunu kullan.)*
- İndirilen `bolge_bbox.osm.xml` dosyasını `netconvert` ile dönüştürürken sadece istenen ana yol ve bağlantılı kavşakları tut, gereksiz ara sokak ve yaya yollarını filtrele.