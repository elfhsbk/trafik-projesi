# Kafka Topic ve Mesaj Şemaları

## 1. `traffic.raw` (SUMO Bridge -> Kafka -> Spark)
SUMO simülasyonundan TraCI ile her adım/örnekleme periyodunda okunan ham kavşak ve yaklaşım verileri.

```json
{
  "event_ts": "2026-12-10T10:30:00.120Z",
  "sim_time": 120.0,
  "run_id": "normal_adaptive_seed11",
  "scenario": "normal",
  "control_mode": "adaptive",
  "seed": 11,
  "junction_id": "J1",
  "queue_length": 6,
  "avg_waiting_time": 14.5,
  "avg_speed": 8.4,
  "occupancy": 0.32,
  "vehicle_count": 12,
  "active_plan": "P0_NORMAL"
}
{
  "window_start": "2026-12-10T10:30:00.000Z",
  "window_end": "2026-12-10T10:30:10.000Z",
  "ingest_ts": "2026-12-10T10:30:10.250Z",
  "run_id": "normal_adaptive_seed11",
  "scenario": "normal",
  "control_mode": "adaptive",
  "seed": 11,
  "junction_id": "J1",
  "avg_queue_length": 6.4,
  "avg_waiting_time": 15.2,
  "avg_speed": 8.1,
  "avg_occupancy": 0.35,
  "record_count": 10
}
{
  "command_ts": "2026-12-10T10:30:10.410Z",
  "source_window_end": "2026-12-10T10:30:10.000Z",
  "run_id": "normal_adaptive_seed11",
  "junction_id": "J1",
  "congestion_level": "HIGH",
  "selected_plan": "P2_HIGH_FLOW",
  "reason": "consecutive_high_windows_reached",
  "applied_ts": "2026-12-10T10:30:10.460Z",
  "e2e_latency_ms": 340
}