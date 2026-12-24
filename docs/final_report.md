# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

## 1. Problem Tanımı

Sabit zamanlı trafik ışıkları, güncel araç yoğunluğunu doğrudan dikkate almadan önceden belirlenmiş faz sürelerini uygular. Talebin kavşaklar arasında veya zaman içinde değiştiği durumlarda bu yaklaşım, boş yaklaşımda gereksiz yeşil süreye ve yoğun yaklaşımda uzayan kuyruğa yol açabilir. Bu çalışmada amaç, simülasyondan alınan ölçümleri akış halinde işleyip sinyal planını gözlenen kuyruk ve bekleme değerlerine göre değiştiren kapalı döngü bir sistem kurmaktır.

Proje gerçek yol ağı verisini SUMO'da çalıştırır; TraCI üzerinden trafik göstergelerini Kafka'ya gönderir. Spark Structured Streaming bu mesajları zaman pencerelerinde toplar. Ayrı çalışan karar servisi eşik kurallarıyla plan seçip sonucu tekrar SUMO'ya yollar. Karar yöntemi makine öğrenmesi (ML) veya pekiştirmeli öğrenme (RL) kullanmaz.

## 2. Seçilen Gerçek Konum ve Yol Ağı

Koridor, `docs/koridor-secimi.md` dosyasına göre Ankara ili Çankaya ilçesinde Hoşdere Caddesi çevresindedir. Belgede yaklaşık konumlar 169 Hoşdere Caddesi, 208 Hoşdere Caddesi ve Çankaya Caddesi olarak verilmiştir. Kavşak sinyal koordinatları sırasıyla `39.8857, 32.8491`, `39.8849, 32.8524` ve `39.8852, 32.8555`; yaklaşık kavşak aralıkları 300 m ve 260 m, toplam koridor uzunluğu yaklaşık 650 m olarak belgelenmiştir. Kaynak, Overpass Turbo üzerinden `highway=traffic_signals` sorgusuyla alınan OpenStreetMap (OSM) verisidir.

Depodaki `sumo/ankara/ankara.osm` OSM XML dosyasıdır. Dosya sınırları 39.8830–39.8885 enlemleri ve 32.8455–32.8585 boylamları arasını kapsar. `ankara.net.xml` başlığındaki üretim bilgisi Eclipse SUMO `netconvert 1.28.0` sürümünü gösterir; gömülü dönüştürme ayarlarında OSM girdisi, UTM projeksiyonu, sinyal tahmini ve sinyal kümelerini birleştirme seçenekleri bulunur. Üretilmiş ağda 15 SUMO `traffic_light` tipi düğüm vardır. TraCI köprüsü bunlardan üç sinyal denetleyicisini kullanır:

- `cluster_4622053955_4622053956_4622053957_4622053958`
- `cluster_12862006207_305208272_4622053966_4622053968_#1more`
- `cluster_112076622_4661050665_4661051801_4661051803_#2more` (köprüde `joinedS_...` denetleyici ID'sine eşlenir)

Bu ID'ler SUMO ağındaki sinyal grubu kimlikleridir. Depoda OSM düğüm kimlikleri ile bu üç köprü kimliği arasında ayrı bir adlandırma tablosu bulunmadığından bire bir adres eşlemesi yapılmamıştır.

## 3. Veri ve Senaryo Hazırlama Süreci

Temel ağ ve rota dosyaları `sumo/ankara/ankara.net.xml` ile `sumo/ankara/ankara.rou.xml` dosyalarındadır. `experiments/prepare_scenarios.py`, bu dosyaları `experiments/scenario_files/` altına kopyalayıp üç deney girdisi üretir:

| Senaryo | Kodda uygulanan değişiklik |
| --- | --- |
| `normal` | Temel ağ ve rota dosyalarının kopyası; rota dosyasında 720 araç bulunuyor. |
| `demand_surge` | Simülasyon süresinin ilk yarısında kalkan araçların kopyaları ikinci yarıya eklenir; üretilen rota dosyasında 1080 araç vardır. |
| `lane_capacity_reduction` | `193200378#3_0` şeridinin hızı `6.945 m/s` yapılır; temel rotalar korunur. |

Deney otomasyonu varsayılan olarak 3600 saniyelik simülasyon süresi, `11`, `22` ve `33` seed değerleri kullanır. Sabit zamanlı ve adaptif modlar aynı senaryo dosyası ve seed ile eşlenerek toplam `3 × 2 × 3 = 18` koşu oluşturur. Çalıştırıcı her koşu için ağ/rota yollarını, seed'i ve kontrol modunu ortam değişkenleriyle köprü sürecine aktarır; SUMO `tripinfo.xml` ve `summary.xml` çıktıları koşu dizinine yazılır.

## 4. Yazılım Mimarisi ve Veri Akışı

Spark analiz servisi ile karar servisi ayrı süreçlerdir. Spark, ham olayları pencerelerde birleştirip metrik topic'ine yazar. Karar servisi yalnızca pencere metriklerini okuyup eşik kurallarına göre komut üretir. Böylece karar mantığı Spark sorgusuna gömülmemiştir.

![Sistem mimarisi ve veri akışı](architecture_diagram.svg)

*Şekil: Simülasyon, analiz, karar, depolama ve sinyal uygulama bileşenleri arasındaki veri akışı.*

Topic adları `.env.example` ve servis kodlarında `traffic.raw`, `traffic.metrics` ve `signal.commands` olarak tanımlıdır. Mesaj alanlarının örnekleri `docs/schemas.md` dosyasındadır:

| Topic | Üreten → tüketen | Öne çıkan içerik |
| --- | --- | --- |
| `traffic.raw` | TraCI Bridge → Kafka → Spark | Zaman, koşu, senaryo, mod, seed, kavşak, kuyruk, bekleme, hız, doluluk, araç sayısı ve etkin plan |
| `traffic.metrics` | Spark → Kafka → ClickHouse ve Decision Service | Pencere başlangıç/bitişi, ortalama kuyruk/bekleme/hız/doluluk ve kayıt sayısı |
| `signal.commands` | Decision Service → Kafka → Bridge ve ClickHouse | Yoğunluk seviyesi, seçilen plan, karar nedeni ve uygulama/gecikme alanları |

`docker-compose.yml` Kafka, Spark, Decision Service, ClickHouse ve Grafana servislerini tanımlar. Kullanım kılavuzundaki `docker compose up -d` komutu bu konteynerleri başlatır. Compose tanımında SUMO/TraCI Bridge servisi yoktur; köprü yerel SUMO kurulumu ve `.env` içindeki `SUMO_HOME` ile ayrı Python süreci olarak çalışır. Bu nedenle komut tek başına simülasyonu ve tam kapalı döngüyü başlatmaz. Harici Kafka portu 29092, ClickHouse portları 8123/9000, Grafana portu 3000 olarak eşlenmiştir.

## 5. Threshold (Eşik Tabanlı) Kontrol Mantığı

Karar servisi ML/RL kullanmaz. Her kavşak ve koşu için son seviye, aday seviye, ardışık pencere sayısı ve son komut zamanı bellekte tutulur. `avg_queue_length` veya `avg_waiting_time` değerlerinden biri ilgili eşiği aşarsa trafik seviyesi yükselir:

| Seviye | Koşul (kuşatıcı eşik) | Sinyal planı | Gerekli ardışık pencere |
| --- | --- | --- | ---: |
| LOW | Kuyruk ≤ 3 ve bekleme ≤ 10 sn | `P0_NORMAL` | 2 |
| MEDIUM | Kuyruk > 3 veya bekleme > 10 sn; HIGH koşulu yok | `P1_MEDIUM_FLOW` | 2 |
| HIGH | Kuyruk > 9 veya bekleme > 29 sn | `P2_HIGH_FLOW` | 3 |

Eşikler `.env.example` değişkenleriyle ayarlanabilir; yukarıdaki değerler kodun varsayılanlarıdır. Yükseliş kararında hedef seviye eşiği kullanılır. Düşüş kararında hysteresis uygulanır: HIGH'dan MEDIUM'a dönmek için kuyruk `9 - 1` değerinin ve bekleme `29 - 3` saniyenin altına; MEDIUM'dan LOW'a dönmek için kuyruk `3 - 1` değerinin ve bekleme `10 - 3` saniyenin altına inmelidir. Ardışık benzersiz pencereler koşulu da sağlanmalıdır. Son başarılı komuttan sonra en az 30 saniye geçmeden yeni komut gönderilmez.

Bridge tarafında orta ve yüksek sinyal planları için yeşil faz süreleri sırasıyla `1.25` ve `1.50` katsayılarıyla ölçeklenir. Spark penceresi 10 saniye, kayma aralığı 5 saniyedir; Bridge'in varsayılan örnekleme aralığı 5 saniyedir.

## 6. Deneysel Tasarım

Deney matrisi üç senaryo (`normal`, `demand_surge`, `lane_capacity_reduction`), iki kontrol modu (`fixed_time`, `adaptive`) ve üç seed (11, 22, 33) çarpımından oluşur. `run_experiments.py` aynı scenario dosyası, seed ve 3600 saniye sınırını mod çiftlerine geçirir; kontrol modu dışında koşullar eşlenmiştir. Script deney listesini `--dry-run` ile gösterir ve hata olduğunda `--continue-on-error` ile sıradaki koşuya geçebilir.

`extract_traffic_metrics.py`, tamamlanmış koşuların SUMO `tripinfo.xml` ve `summary.xml` dosyalarından tamamlanan araç sayısını, saatlik throughput'u, ortalama bekleme ve seyahat süresini, zaman kaybını, rota uzunluğunu, ağırlıklı ortalama hızı, araç başına duruş sayısını, ortalama ve tepe duraklayan araç sayısını çıkarır. `generate_charts.py` senaryo ve kontrol modu başına 3 seed satırının aritmetik ortalamasını hesaplar; yüzde değişim `(adaptif - sabit) / sabit × 100` formülüyle üretilir. Pozitif değer metriğin adaptif modda arttığını, hız ve throughput için negatif değer düşüşü gösterir.

İlk Windows çalıştırmasında `kafka-python` kaynaklı `ValueError: Invalid file descriptor: -1` soket hatası görüldüğü, ardından koşuların yeniden denendiği proje çalışma notunda belirtilmiştir. Mevcut `bridge/traffic_producer.py` Kafka producer'ı `retries=5` ile oluşturuyor ve deney dizininde `20261223_retry_...` adlı yeniden koşu çıktıları bulunuyor. Kaynakta ayrıca bu hata metnini yakalayan veya producer nesnesini yeniden oluşturan özel bir Windows socket düzeltmesi görünmüyor; bu nedenle rapor, düzeltmeyi kanıtlanandan daha kapsamlı göstermemektedir.

## 7. Sonuçlar

### Sabit zamanlı ve adaptif kontrol karşılaştırması

Aşağıdaki değerler `experiments/comparison_summary.csv` dosyasındaki 3 seed ortalamalarıdır. Yüzde değişim sabit zamanlı ortalamaya göre hesaplanmıştır.

| Senaryo | Gösterge | Sabit zamanlı | Adaptif | Değişim |
| --- | --- | ---: | ---: | ---: |
| Normal | Ortalama bekleme (sn) | 27.702 | 31.809 | +14.83% |
| Normal | Ortalama seyahat (sn) | 137.500 | 142.678 | +3.77% |
| Normal | Ortalama duraklayan araç | 5.541 | 6.435 | +16.13% |
| Normal | Araç başına duruş | 1.101 | 1.245 | +13.14% |
| Normal | Ağırlıklı ortalama hız (km/sa) | 31.198 | 30.065 | −3.63% |
| Normal | Throughput (araç/saat) | 693.667 | 689.000 | −0.67% |
| Talep artışı | Ortalama bekleme (sn) | 27.702 | 31.139 | +12.41% |
| Talep artışı | Ortalama seyahat (sn) | 137.500 | 141.784 | +3.12% |
| Talep artışı | Ortalama duraklayan araç | 5.541 | 6.269 | +13.14% |
| Talep artışı | Araç başına duruş | 1.101 | 1.221 | +10.90% |
| Talep artışı | Ağırlıklı ortalama hız (km/sa) | 31.198 | 30.265 | −2.99% |
| Talep artışı | Throughput (araç/saat) | 693.667 | 691.000 | −0.38% |
| Şerit kapasitesi düşüşü | Ortalama bekleme (sn) | 27.738 | 31.386 | +13.15% |
| Şerit kapasitesi düşüşü | Ortalama seyahat (sn) | 137.668 | 142.203 | +3.29% |
| Şerit kapasitesi düşüşü | Ortalama duraklayan araç | 5.539 | 6.308 | +13.88% |
| Şerit kapasitesi düşüşü | Araç başına duruş | 1.093 | 1.231 | +12.62% |
| Şerit kapasitesi düşüşü | Ağırlıklı ortalama hız (km/sa) | 31.164 | 30.150 | −3.25% |
| Şerit kapasitesi düşüşü | Throughput (araç/saat) | 693.000 | 691.333 | −0.24% |

### Grafikler

Şekil 1, normal, talep artışı ve şerit kapasitesi düşüşü senaryolarında sabit zamanlı ve adaptif modların üç seed ortalamasını gösterir.

![Sabit zamanlı ve adaptif ortalama bekleme süreleri](../experiments/charts/waiting_time_comparison.png)

**Şekil 1: Ortalama bekleme süresi.** Adaptif değerler senaryoya göre 31.139–31.809 sn; sabit zamanlı değerler 27.702–27.738 sn aralığındadır.

![Sabit zamanlı ve adaptif ortalama seyahat süreleri](../experiments/charts/travel_time_comparison.png)

**Şekil 2: Ortalama seyahat süresi.** Adaptif modda 141.784–142.678 sn, sabit zamanlı modda 137.500–137.668 sn ölçülmüştür.

![Sabit zamanlı ve adaptif duraklayan araç sayıları](../experiments/charts/halting_vehicles_comparison.png)

**Şekil 3: Ortalama duraklayan araç sayısı.** Senaryoya göre sabit zamanlı 5.539–5.541, adaptif 6.269–6.435 araçtır.

![Sabit zamanlı ve adaptif araç başına duruş sayıları](../experiments/charts/stops_per_vehicle_comparison.png)

**Şekil 4: Araç başına duruş.** Sabit zamanlı mod 1.093–1.101; adaptif mod 1.221–1.245 aralığındadır.

![Sabit zamanlı ve adaptif ağırlıklı ortalama hızlar](../experiments/charts/average_speed_comparison.png)

**Şekil 5: Ağırlıklı ortalama hız.** Adaptif mod 30.065–30.265 km/sa; sabit zamanlı mod 31.164–31.198 km/sa aralığındadır.

![Sabit zamanlı ve adaptif throughput değerleri](../experiments/charts/throughput_comparison.png)

**Şekil 6: Saatlik throughput.** Adaptif mod 689.000–691.333, sabit zamanlı mod 693.000–693.667 araç/saat üretmiştir.

## 8. Tartışma ve Yeniden Üretilebilirlik

Bu veri setinde adaptif modun bekleme süresi, seyahat süresi ve duruş göstergeleri her senaryoda sabit zamanlı moddan yüksektir; hız ve throughput ise daha düşüktür. Mevcut eşikler, pencere sayıları ve plan süreleri bu koridor ve talep düzeyi için yeterince kalibre edilmemiş olabilir. Pencere ortalamalarını eşiklerle sınıflandırıp birkaç pencere boyunca aynı aday seviyeyi beklemek karar gecikmesi yaratabilir. Hysteresis ve 30 saniyelik minimum aralık gereksiz hızlı geçişleri azaltırken, yoğunluk değişimlerinde uygun faza geçişi de geciktirebilir. Ölçüm verisi, faz süreleri ve kavşak bazlı kuyruklar üzerinden eşikleri yeniden kalibre etmek; farklı eşik kümelerini ayrı deneylerle karşılaştırmak gerekir. Bu açıklama olası mekanizmayı tartışır; CSV'ler tek başına nedensellik kanıtlamaz.

`normal` ve `demand_surge` için sabit zamanlı CSV metriklerinin birebir aynı çıkması önemli bir tutarlılık sorunudur. Üretilmiş senaryo dosyaları araç sayısı bakımından farklıdır (normal 720, demand_surge 1080), fakat CSV'de sabit zamanlı üç seed'in tamamlanan araç, bekleme, seyahat, hız ve throughput değerleri aynıdır. Bu sonuç senaryo farkının simülasyona yansımadığını veya çıktı dosyalarının yanlış eşleştiğini düşündürür; yalnızca mevcut CSV'lerden kesin nedeni belirlemek mümkün değildir. Yeniden deneyde her koşu için kullanılan route path ve SUMO komutunu loglamak, rota dosyasının benzersiz araç sayısını başlangıçta doğrulamak, temiz çıktı dizini kullanmak ve senaryo bazında beklenen talep artışını otomatik kontrol etmek önerilir.

README ortam dosyası hazırlama, compose servislerini başlatma ve yerel Bridge'i çalıştırma adımlarını verir. Ancak başka bir bilgisayarda uçtan uca yeniden üretilebilirlik doğrulamasına dair depoda test kaydı yoktur; bu raporda böyle bir doğrulama yapılmış gibi sunulmamıştır. Ayrıca `docker compose up` yalnızca Compose servislerini çalıştırır; SUMO Bridge'in ayrı başlatılması ve Kafka topic'lerinin kullanılabilir olması gerekir. Compose'ta Kafka topic auto-create kapalıdır ve depoda topic oluşturma servisi görünmediğinden yeni kurulumda topic oluşturma/başlangıç adımı ayrıca doğrulanmalıdır. Rapordaki sayısal sonuçlar mevcut CSV'lerin içeriğidir; yeni bir tam deney bu çalışmada başlatılmamıştır.

## 9. Kullanılan Harita, Veri Kaynağı ve Üçüncü Taraf Kütüphaneler

- **OpenStreetMap (OSM):** Ankara/Çankaya yol ağı; OSM ve katkıda bulunanlar lisansı dosya üst bilgisinde ODbL olarak belirtilir. Koridor dokümanı trafik ışığı sorgusu için Overpass Turbo'yu kaynak gösterir.
- **SUMO ve TraCI:** Ağ ve araç simülasyonu, sinyal denetimi ve Python bağlantısı. Depodaki net dosyası SUMO `netconvert 1.28.0` üretim bilgisini taşır. `.env.example` SUMO kurulum yolu ve örnek parametreleri tanımlar.
- **Apache Kafka:** Bridge, Spark ve karar servisi arasında mesajlaşma. Compose imajı `apache/kafka:3.7.0`.
- **Apache Spark Structured Streaming:** Kafka'dan okuma, 10 saniyelik pencereler ve 5 saniyelik kayma ile metrik üretimi. Compose imajı `apache/spark:3.5.3`.
- **ClickHouse:** Kafka motoru ve materialized view ile metrik/komut saklama. Compose imajı `clickhouse/clickhouse-server:24.8`.
- **Grafana:** ClickHouse dashboard görselleştirmesi. Compose imajı `grafana/grafana:11.3.0`; provisioning datasource eklentisi `grafana-clickhouse-datasource`.
- **Docker Compose:** Kafka, Spark, karar servisi, ClickHouse ve Grafana servislerinin yerel orkestrasyonu. Karar servisi konteyneri `python:3.11-slim` imajını kullanır.
- **Python paketleri (`requirements.txt`):** `kafka-python==3.0.13` ve `python-dotenv==1.2.4`. Bridge, SUMO kurulumundaki `traci` ve `sumolib` modüllerini kullanır. Grafik kodu ayrıca `matplotlib` ve `numpy` import eder; kök `requirements.txt` bu ikisini pinlememektedir. Spark tarafında PySpark, Spark imajıyla sağlanır.

## 10. Proje Ekibi

| Öğrenci Adı Soyadı | Öğrenci Numarası |
| --- | ---: |
| Elif Güngören | 241307076 |
| Elif Hasbek | 241307037 |