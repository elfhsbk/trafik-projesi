# Sistem Mimarisi ve Veri Akışı Diyagramı

```mermaid
flowchart LR
    OSM[OpenStreetMap Yol Ağı] -->|netconvert / osmWebWizard| SUMO[SUMO Trafik Simülasyonu\nEn Az 3 Bağlantılı Kavşak]
    SUMO -->|TraCI Veri Okuma| PRODUCER[Python TraCI Bridge\nProducer]
    PRODUCER -->|traffic.raw| KAFKA[(Apache Kafka\nOlay Akışı)]
    KAFKA -->|traffic.raw| SPARK[Spark Structured Streaming\nPencere Tabanlı Analiz]
    SPARK -->|traffic.metrics| KAFKA
    KAFKA -->|traffic.metrics| CH[(ClickHouse\nZaman Serisi Depo)]
    KAFKA -->|traffic.metrics| DECISION[Karar Servisi\nEşik + Hysteresis + Min. Aralık]
    DECISION -->|signal.commands| KAFKA
    KAFKA -->|signal.commands| CH
    KAFKA -->|signal.commands| CONSUMER[Python TraCI Bridge\nConsumer]
    CONSUMER -->|TraCI Sinyal Planı Geri Besleme| SUMO
    CH -->|SQL Sorguları| GRAFANA[Grafana\nGerçek Zamanlı Dashboard]