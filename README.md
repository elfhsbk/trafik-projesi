# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

Bu proje, Ankara Çankaya Hoşdere Caddesi çevresindeki OpenStreetMap yol ağı üzerinde SUMO ile trafik simülasyonu yürütür. TraCI üzerinden alınan veriler Kafka'ya aktarılır; Spark Structured Streaming kavşak bazlı trafik göstergelerini hesaplar. Karar servisi bu göstergelere ve eşik, ardışık pencere, hysteresis ve minimum kontrol aralığı kurallarına göre sinyal planı seçer. Sistem makine öğrenmesi veya pekiştirmeli öğrenme kullanmaz.

## İsterlerle İlişki

- **Gerçek yol ağı ve bağlı sinyalize kavşaklar:** Ankara/Çankaya koridorunun OSM ağı `sumo/ankara/` altındadır. Koridor seçimi ve kavşak bilgileri [`docs/koridor-secimi.md`](docs/koridor-secimi.md) dosyasındadır.
- **Kapalı döngü adaptif kontrol:** TraCI köprüsü `traffic.raw` verisini yayınlar ve `signal.commands` mesajlarını SUMO'ya uygular. Karar servisi eşik tabanlı çalışır.
- **Büyük veri akışı:** Kafka, Spark Structured Streaming ve ClickHouse veri hattında; Grafana görselleştirme katmanında yer alır.
- **Karşılaştırmalı deney:** `normal`, `demand_surge` ve `lane_capacity_reduction` senaryoları; `fixed_time` ve `adaptive` kontrol modları; 11, 22 ve 33 seed değerleri ile toplam 18 koşu çalıştırılır.
- **Ölçüm ve raporlama:** Deney sonuçları araç yolculuk ve trafik ölçümlerini CSV raporları ve grafikler halinde üretir.

## Mimari ve Veri Akışı

1. **SUMO + TraCI:** `sumo/ankara/` içindeki ağı ve trafik akışını simüle eder.
2. **Veri köprüsü:** [`bridge/traffic_producer.py`](bridge/traffic_producer.py) araç ve kavşak verilerini `traffic.raw` topic'ine yollar; `signal.commands` mesajlarını simülasyona uygular.
3. **Akış analizi:** [`spark/streaming_metrics.py`](spark/streaming_metrics.py) pencere bazında kuyruk, bekleme, hız ve doluluk metriklerini hesaplar; `traffic.metrics` topic'ine ve ClickHouse'a yazar.
4. **Karar servisi:** [`controller/decision_service.py`](controller/decision_service.py) metrikleri değerlendirip seçilen sinyal planını `signal.commands` topic'ine yayınlar.
5. **İzleme:** ClickHouse verileri Grafana dashboard'unda görüntülenir.

Ayrıntılı mimari için [`docs/architecture.md`](docs/architecture.md) ve mesaj alanları için [`docs/schemas.md`](docs/schemas.md) dosyalarına bakın.

## Depo Yapısı

- `bridge/` — SUMO ile Kafka arasındaki TraCI köprüsü
- `clickhouse/` — Veritabanı başlangıç şeması
- `controller/` — Eşik tabanlı karar servisi
- `docs/` — Mimari, koridor ve mesaj şeması belgeleri
- `experiments/` — Senaryo, koşu, metrik ve grafik araçları
- `grafana/` — Veri kaynağı ve dashboard tanımları
- `spark/` — Spark Structured Streaming uygulaması
- `sumo/` — Ankara ağı ve SUMO dosyaları
- `.env.example` — Örnek ortam değişkenleri
- `docker-compose.yml` — Kafka, Spark, ClickHouse ve Grafana servisleri
- `requirements.txt` — Yerel Python bağımlılıkları

## Kurulum ve Çalıştırma

### Ön Koşullar

- Docker ve Docker Compose
- Python 3.11 veya üzeri
- SUMO ve TraCI Python modülü (yerel SUMO deneyleri için)

### 1. Ortam değişkenlerini hazırlayın

Topic adları, eşik değerleri ve servis parametreleri `.env` dosyasından okunur. Örnek dosyayı kopyalayın:

```bash
cp .env.example .env
```

Windows PowerShell için:

```powershell
Copy-Item .env.example .env
```

`.env` içindeki `SUMO_HOME` değerini kendi SUMO kurulum dizininize göre düzenleyin. Diğer topic ve servis ayarları da bu dosyadan okunur.

### 2. Tüm servisleri başlatın

```bash
docker compose up -d
```

Servis durumunu doğrulayın:

```bash
docker compose ps
```

- **Grafana:** <http://localhost:3000>
- **ClickHouse:** <http://localhost:8123>

Compose dosyası Kafka, Spark, ClickHouse ve Grafana servislerini başlatır. SUMO/TraCI üreticisi yerel süreçtir; SUMO kurulumunuz hazır olunca ayrı terminalde başlatabilirsiniz:

```bash
python bridge/traffic_producer.py
```

### 3. Deneyleri yeniden üretin (3 senaryo × 2 kontrol × 3 seed = 18 koşu)

Senaryo dosyalarını (`normal`, `demand_surge`, `lane_capacity_reduction`) hazırlayın:

```bash
python experiments/prepare_scenarios.py
```

Üç senaryo, iki kontrol modu ve üç seed ile 18 koşuyu çalıştırın. Her koşunun varsayılan süresi 3600 saniyedir:

```bash
python experiments/run_experiments.py --continue-on-error
```

Trafik metrik raporunu ve karşılaştırma grafiklerini üretin:

```bash
python experiments/extract_traffic_metrics.py
```

Karşılaştırma grafiklerini oluşturun:

```bash
python experiments/generate_charts.py
```

Sonuçlar `experiments/results/` altında koşu bazında; CSV raporları `experiments/traffic_metrics_report.csv` ve `experiments/comparison_summary.csv` dosyalarında; grafikler `experiments/charts/` altında tutulur. Sistem metriklerini ayrıca çıkarmak için:

```bash
python experiments/extract_system_metrics.py
```

## Yapılandırma

Topic isimleri, Kafka adresleri, Spark pencere süreleri, ClickHouse ve Grafana ayarları `.env` dosyasından sağlanır. Adaptif kontrol eşikleri ve ardışık pencere sayıları da `.env.example` içindeki `LOW_*`, `MEDIUM_*`, `HIGH_*`, `HYSTERESIS_*` ve `MIN_CONTROL_INTERVAL_SECONDS` değişkenleriyle yapılandırılır.
