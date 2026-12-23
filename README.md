# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

Bu proje, OpenStreetMap (OSM) üzerinden alınan gerçek kentsel yol ağına ait **en az 3 bağlantılı sinyalize kavşak** üzerinde, **eşik tabanlı (threshold)** adaptif trafik sinyal kontrolü uygulayan kapalı döngü bir büyük veri ve simülasyon sistemidir. Sistemde makine öğrenmesi (ML) veya pekiştirmeli öğrenme (RL) kullanılmamakta; kontrol kararları yalnızca ölçülebilir trafik göstergelerine, ardışık pencere sayısına, hysteresis ve minimum kontrol aralığı kurallarına dayanmaktadır.

## Sistem Mimarisi ve Veri Akışı

Sistem aşağıdaki katmanlardan oluşur ve analiz katmanı (Spark) ile kontrol katmanı (Karar Servisi) birbirinden bağımsız çalışır:

1. **Simülasyon (SUMO + TraCI):** `sumo/ankara` altındaki yol ağı üzerinde trafik senaryolarını çalıştırır.
2. **Veri Üreticisi (`bridge/traffic_producer.py`):** TraCI aracılığıyla araç/kavşak verilerini okuyup Apache Kafka'ya (`traffic.raw`) yayınlar; `signal.commands` topic'inden gelen plan değişikliklerini SUMO'ya geri besler.
3. **Akış Analizi (`spark/streaming_metrics.py`):** Apache Spark Structured Streaming ile Kafka'dan gelen verileri kısa zaman pencerelerinde işleyerek kavşak bazlı göstergeleri (kuyruk uzunluğu, ortalama bekleme süresi, ortalama hız, doluluk) üretir ve `traffic.metrics` ile ClickHouse'a yazar.
4. **Karar Servisi (`controller/decision_service.py`):** Spark'tan bağımsız olarak göstergeleri okur; düşük/orta/yüksek yoğunluk eşikleri, ardışık pencere kontrolü, hysteresis ve minimum kontrol aralığı kurallarıyla ön tanımlı sinyal planını seçip `signal.commands` topic'ine gönderir.
5. **Depolama ve Görselleştirme (ClickHouse & Grafana):** Zaman serisi verileri ve uçtan uca gecikme ölçümleri ClickHouse'ta saklanır, Grafana dashboard üzerinden canlı olarak izlenir.

## Klasör Yapısı

```text
trafik-projesi/
├── bridge/                  # SUMO <-> Kafka TraCI köprü servisi
├── clickhouse/              # ClickHouse veritabanı şema tanımı (init.sql)
├── controller/              # Bağımsız eşik tabanlı karar servisi
├── docs/                    # Mimari, koridor seçimi ve mesaj şeması belgeleri
├── experiments/             # Senaryo üretimi, 18 koşuluk otomasyon, metrik ve grafik scriptleri
│   ├── charts/              # Sabit zamanlı vs adaptif karşılaştırma grafikleri
│   ├── prepare_scenarios.py
│   ├── run_experiments.py
│   ├── extract_traffic_metrics.py
│   ├── extract_system_metrics.py
│   └── generate_charts.py
├── grafana/                 # Grafana datasource ve dashboard provisioning dosyaları
├── spark/                   # Spark Structured Streaming analiz servisi
├── sumo/                    # Ankara yol ağı ve senaryo dosyaları
├── .env.example             # Örnek harici ortam değişkenleri
├── docker-compose.yml       # Tek komutla tüm servis orkestrasyonu
└── requirements.txt         # Yerel Python bağımlılıkları

# Kurulum ve Çalıştırma
Ön Koşullar
Docker ve Docker Compose

Python 3.11+

SUMO (TraCI desteği ile)

1. Ortam Değişkenlerini Hazırlayın
Topic adları, eşik değerleri ve servis parametreleri kod içine gömülmemiş olup .env dosyasından okunur:

Bash
cp .env.example .env
2. Tüm Servisleri Tek Komutla Ayağa Kaldırın
Bash
docker-compose up -d
Servis durumlarını doğrulamak için:

Bash
docker ps
Grafana: http://localhost:3000

ClickHouse: http://localhost:8123

Deneylerin Yeniden Üretilmesi (3 Senaryo × 2 Kontrol × 3 Seed = 18 Koşu)
Senaryo dosyalarını hazırlayın (normal, demand_surge, lane_capacity_reduction):

Bash
python experiments/prepare_scenarios.py
Tüm 18 deney koşusunu çalıştırın (her koşu 3600 saniye, seed: 11, 22, 33):

Bash
python experiments/run_experiments.py --continue-on-error
Trafik metriklerini ve % değişim özetini çıkarın:

Bash
python experiments/extract_traffic_metrics.py
python experiments/generate_charts.py
Oluşan çıktılar experiments/traffic_metrics_report.csv, experiments/comparison_summary.csv ve experiments/charts/ altında kaydedilir.