import json
import os
import time
from datetime import datetime, timezone
from dotenv import load_dotenv
from kafka import KafkaConsumer, KafkaProducer

load_dotenv()
BOOTSTRAP = os.getenv("KAFKA_EXTERNAL_BOOTSTRAP", "localhost:29092")
TOPIC_RAW = os.getenv("TOPIC_RAW_TRAFFIC", "traffic.raw")
TOPIC_METRICS = os.getenv("TOPIC_TRAFFIC_METRICS", "traffic.metrics")

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print("15 saniye boyunca J1 kavsagi icin ornek ham veri gonderiliyor...")
for i in range(15):
    msg = {
        "event_ts": datetime.now(timezone.utc).isoformat(),
        "sim_time": float(i + 1),
        "run_id": "slice_test_01",
        "scenario": "normal",
        "control_mode": "adaptive",
        "seed": 11,
        "junction_id": "J1",
        "queue_length": 4 + (i % 5),
        "avg_waiting_time": 10.0 + i,
        "avg_speed": 8.5,
        "occupancy": 0.30,
        "vehicle_count": 10,
        "active_plan": "P0_NORMAL",
    }
    producer.send(TOPIC_RAW, msg)
    producer.flush()
    time.sleep(1)

print("Spark cikti kanali (traffic.metrics) dinleniyor...")
consumer = KafkaConsumer(
    TOPIC_METRICS,
    bootstrap_servers=BOOTSTRAP,
    auto_offset_reset="earliest",
    consumer_timeout_ms=15000,
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

found = False
for record in consumer:
    print("SPARK PENCERE CIKTISI:", record.value)
    found = True
    break

if not found:
    print("Henuz pencere ciktisi gelmedi, Spark loglarini kontrol edin: docker logs trafik-spark")