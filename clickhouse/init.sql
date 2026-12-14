CREATE DATABASE IF NOT EXISTS traffic_db;

-- 1. Spark'tan gelen pencere bazli trafik gostergeleri (Ana Zaman Serisi Tablosu)
CREATE TABLE IF NOT EXISTS traffic_db.traffic_metrics
(
    window_start DateTime64(3, 'UTC'),
    window_end DateTime64(3, 'UTC'),
    ingest_ts DateTime64(3, 'UTC'),
    run_id String,
    scenario String,
    control_mode String,
    seed Int32,
    junction_id String,
    avg_queue_length Float64,
    avg_waiting_time Float64,
    avg_speed Float64,
    avg_occupancy Float64,
    record_count UInt64
)
ENGINE = MergeTree()
ORDER BY (run_id, junction_id, window_start);

-- Kafka traffic.metrics tuketici tablosu
CREATE TABLE IF NOT EXISTS traffic_db.traffic_metrics_kafka
(
    window_start String,
    window_end String,
    ingest_ts String,
    run_id String,
    scenario String,
    control_mode String,
    seed Int32,
    junction_id String,
    avg_queue_length Float64,
    avg_waiting_time Float64,
    avg_speed Float64,
    avg_occupancy Float64,
    record_count UInt64
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'traffic.metrics',
    kafka_group_name = 'clickhouse_metrics_consumer',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1;

-- Kafka'dan gelen her metrik satirini otomatik MergeTree tablosuna aktaran Materialized View
CREATE MATERIALIZED VIEW IF NOT EXISTS traffic_db.traffic_metrics_mv
TO traffic_db.traffic_metrics
AS SELECT
    parseDateTime64BestEffort(window_start, 3, 'UTC') AS window_start,
    parseDateTime64BestEffort(window_end, 3, 'UTC') AS window_end,
    parseDateTime64BestEffort(ingest_ts, 3, 'UTC') AS ingest_ts,
    run_id,
    scenario,
    control_mode,
    seed,
    junction_id,
    avg_queue_length,
    avg_waiting_time,
    avg_speed,
    avg_occupancy,
    record_count
FROM traffic_db.traffic_metrics_kafka;

-- 2. Karar Servisi ve SUMO Bridge'den gelen sinyal degisikligi
CREATE TABLE IF NOT EXISTS traffic_db.signal_commands
(
    command_ts DateTime64(3, 'UTC'),
    source_window_end DateTime64(3, 'UTC'),
    run_id String,
    junction_id String,
    congestion_level String,
    selected_plan String,
    reason String,
    applied_ts Nullable(DateTime64(3, 'UTC')),
    e2e_latency_ms Nullable(Float64)
)
ENGINE = MergeTree()
ORDER BY (run_id, junction_id, command_ts);

-- Kafka komut tuketici tablosu
CREATE TABLE IF NOT EXISTS traffic_db.signal_commands_kafka
(
    command_ts String,
    source_window_end String,
    run_id String,
    junction_id String,
    congestion_level String,
    selected_plan String,
    reason String,
    applied_ts Nullable(String),
    e2e_latency_ms Nullable(Float64)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'signal.commands',
    kafka_group_name = 'clickhouse_commands_consumer',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1;

-- Kafka mesajlarini ClickHouse tablosuna aktaran Materialized View
CREATE MATERIALIZED VIEW IF NOT EXISTS traffic_db.signal_commands_mv
TO traffic_db.signal_commands
AS SELECT
    parseDateTime64BestEffort(command_ts, 3, 'UTC') AS command_ts,
    parseDateTime64BestEffort(source_window_end, 3, 'UTC') AS source_window_end,
    run_id,
    junction_id,
    congestion_level,
    selected_plan,
    reason,
    parseDateTime64BestEffortOrNull(applied_ts, 3, 'UTC') AS applied_ts,
    e2e_latency_ms
FROM traffic_db.signal_commands_kafka;