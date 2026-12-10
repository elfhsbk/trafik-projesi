import json
import os
import random
import time
from datetime import datetime, timezone
from dotenv import load_dotenv
from kafka import KafkaProducer

load_dotenv()
BOOTSTRAP = os.getenv("KAFKA_EXTERNAL_BOOTSTRAP", "localhost:29092")
TOPIC_RAW = os.getenv("TOPIC_RAW_TRAFFIC", "traffic.raw")
TOPIC_COMMANDS = os.getenv("TOPIC_SIGNAL_COMMANDS", "signal.commands")

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

junctions = ["J1", "J2", "J3"]
plans = {"J1": "P0_NORMAL", "J2": "P0_NORMAL", "J3": "P0_NORMAL"}

print("3 baglantili kavsak (J1, J2, J3) ve kontrol kararlari icin test akisi baslatiliyor...")
for step in range(15):
    now = datetime.now(timezone.utc)
    for j in junctions:
        q_len = random.randint(2, 16) if j == "J2" else random.randint(1, 8)
        raw_msg = {
            "event_ts": now.isoformat(),
            "sim_time": float(step + 1),
            "run_id": "dashboard_verify_01",
            "scenario": "ani_talep_artisi",
            "control_mode": "adaptive",
            "seed": 11,
            "junction_id": j,
            "queue_length": q_len,
            "avg_waiting_time": round(q_len * 2.4, 2),
            "avg_speed": round(max(2.0, 12.0 - q_len * 0.5), 2),
            "occupancy": round(min(0.95, q_len * 0.05), 2),
            "vehicle_count": q_len + 4,
            "active_plan": plans[j],
        }
        producer.send(TOPIC_RAW, raw_msg)

        if q_len >= 12 and plans[j] != "P2_HIGH_FLOW":
            plans[j] = "P2_HIGH_FLOW"
            cmd_msg = {
                "command_ts": now.isoformat(),
                "source_window_end": now.isoformat(),
                "run_id": "dashboard_verify_01",
                "junction_id": j,
                "congestion_level": "HIGH",
                "selected_plan": plans[j],
                "reason": "consecutive_high_windows_reached",
                "applied_ts": datetime.now(timezone.utc).isoformat(),
                "e2e_latency_ms": random.randint(140, 320),
            }
            producer.send(TOPIC_COMMANDS, cmd_msg)
        elif q_len <= 5 and plans[j] != "P0_NORMAL":
            plans[j] = "P0_NORMAL"
            cmd_msg = {
                "command_ts": now.isoformat(),
                "source_window_end": now.isoformat(),
                "run_id": "dashboard_verify_01",
                "junction_id": j,
                "congestion_level": "LOW",
                "selected_plan": plans[j],
                "reason": "hysteresis_recovery",
                "applied_ts": datetime.now(timezone.utc).isoformat(),
                "e2e_latency_ms": random.randint(120, 260),
            }
            producer.send(TOPIC_COMMANDS, cmd_msg)

    producer.flush()
    time.sleep(1)

print("Test akisi tamamlandi. Grafana dashboard'u kontrol edin.")