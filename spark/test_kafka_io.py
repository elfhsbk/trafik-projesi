import json
import os
from datetime import datetime, timezone
from dotenv import load_dotenv
from kafka import KafkaProducer, KafkaConsumer

load_dotenv()
BOOTSTRAP = os.getenv("KAFKA_EXTERNAL_BOOTSTRAP", "localhost:29092")
TOPIC = os.getenv("TOPIC_RAW_TRAFFIC", "traffic.raw")

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

sample_msg = {
    "event_ts": datetime.now(timezone.utc).isoformat(),
    "sim_time": 10.0,
    "run_id": "test_run",
    "junction_id": "J1",
    "queue_length": 4,
    "avg_waiting_time": 12.0,
    "avg_speed": 9.2,
    "occupancy": 0.25
}

producer.send(TOPIC, sample_msg)
producer.flush()
print("Gonderilen mesaj:", sample_msg)

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BOOTSTRAP,
    auto_offset_reset="earliest",
    consumer_timeout_ms=3000,
    value_deserializer=lambda m: json.loads(m.decode("utf-8"))
)

for msg in consumer:
    print("Okunan mesaj:", msg.value)
    break