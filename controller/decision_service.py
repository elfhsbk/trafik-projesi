import json
import logging
import os
import signal
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Optional

from dotenv import load_dotenv
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError

load_dotenv()

# --------------------------------------------------
# LOGGING
# --------------------------------------------------

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s [%(levelname)s] %(message)s"
)

logger = logging.getLogger("decision-service")

# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

KAFKA_BOOTSTRAP = os.getenv(
    "KAFKA_INTERNAL_BOOTSTRAP", "kafka:9092"
)

INPUT_TOPIC = os.getenv(
    "TOPIC_TRAFFIC_METRICS", "traffic.metrics"
)

OUTPUT_TOPIC = os.getenv(
    "TOPIC_SIGNAL_COMMANDS", "signal.commands"
)

CONSUMER_GROUP = os.getenv(
    "DECISION_CONSUMER_GROUP", "traffic-decision-service"
)

LOW_QUEUE_MAX = float(os.getenv("LOW_QUEUE_MAX", "3"))
MEDIUM_QUEUE_MAX = float(os.getenv("MEDIUM_QUEUE_MAX", "9"))

LOW_WAIT_MAX = float(os.getenv("LOW_WAIT_MAX", "10"))
MEDIUM_WAIT_MAX = float(os.getenv("MEDIUM_WAIT_MAX", "29"))

HIGH_CONSECUTIVE_WINDOWS = int(
    os.getenv("HIGH_CONSECUTIVE_WINDOWS", "3")
)

MEDIUM_CONSECUTIVE_WINDOWS = int(
    os.getenv("MEDIUM_CONSECUTIVE_WINDOWS", "2")
)

LOW_CONSECUTIVE_WINDOWS = int(
    os.getenv("LOW_CONSECUTIVE_WINDOWS", "2")
)

HYSTERESIS_QUEUE = float(
    os.getenv("HYSTERESIS_QUEUE", "1")
)

HYSTERESIS_WAIT = float(
    os.getenv("HYSTERESIS_WAIT", "3")
)

MIN_CONTROL_INTERVAL = int(
    os.getenv("MIN_CONTROL_INTERVAL_SECONDS", "30")
)

PLAN_LOW = "P0_NORMAL"
PLAN_MEDIUM = "P1_MEDIUM_FLOW"
PLAN_HIGH = "P2_HIGH_FLOW"

LEVELS = {
    "LOW": 0,
    "MEDIUM": 1,
    "HIGH": 2
}

PLANS = {
    "LOW": PLAN_LOW,
    "MEDIUM": PLAN_MEDIUM,
    "HIGH": PLAN_HIGH
}

RUNNING = True


# --------------------------------------------------
# STATE
# --------------------------------------------------

@dataclass
class JunctionState:
    current_level: str = "LOW"
    candidate_level: Optional[str] = None
    consecutive_windows: int = 0
    last_command_time: float = 0.0
    last_window_end: Optional[str] = None


junction_states = {}


# --------------------------------------------------
# HELPERS
# --------------------------------------------------

def utc_now():
    return datetime.now(timezone.utc).isoformat(
        timespec="milliseconds"
    ).replace("+00:00", "Z")


def parse_timestamp(value):
    if not value:
        return None

    try:
        return datetime.fromisoformat(
            value.replace("Z", "+00:00")
        )
    except (ValueError, TypeError):
        return None


def classify_traffic(queue_length, waiting_time):
    """
    Trafik yoğunluğunu kuyruk ve bekleme süresine göre
    sınıflandırır.

    Eşikler deneysel başlangıç değerleridir.
    """

    if (
        queue_length > MEDIUM_QUEUE_MAX
        or waiting_time > MEDIUM_WAIT_MAX
    ):
        return "HIGH"

    if (
        queue_length > LOW_QUEUE_MAX
        or waiting_time > LOW_WAIT_MAX
    ):
        return "MEDIUM"

    return "LOW"


def get_required_windows(level):
    if level == "HIGH":
        return HIGH_CONSECUTIVE_WINDOWS

    if level == "MEDIUM":
        return MEDIUM_CONSECUTIVE_WINDOWS

    return LOW_CONSECUTIVE_WINDOWS


def apply_hysteresis(target_level, current_level,
                     queue_length, waiting_time):

    current_rank = LEVELS[current_level]
    target_rank = LEVELS[target_level]

    # Yo?unluk art???nda normal e?ikleri kullan.
    if target_rank > current_rank:
        return target_level

    # Ayn? seviyede kal.
    if target_rank == current_rank:
        return target_level

    # HIGH -> MEDIUM ge?i?inde MEDIUM geri d?n?? e?i?i.
    if current_level == "HIGH":
        if (
            queue_length > MEDIUM_QUEUE_MAX - HYSTERESIS_QUEUE
            or waiting_time > MEDIUM_WAIT_MAX - HYSTERESIS_WAIT
        ):
            return "HIGH"

        return target_level

    # MEDIUM -> LOW ge?i?inde LOW geri d?n?? e?i?i.
    if current_level == "MEDIUM":
        if (
            queue_length > LOW_QUEUE_MAX - HYSTERESIS_QUEUE
            or waiting_time > LOW_WAIT_MAX - HYSTERESIS_WAIT
        ):
            return "MEDIUM"

        return "LOW"

    return target_level


# --------------------------------------------------
# COMMAND CREATION
# --------------------------------------------------

def create_command(metric, level, reason):
    command_time = utc_now()

    return {
        "command_ts": command_time,
        "source_window_end": metric["window_end"],
        "run_id": metric["run_id"],
        "junction_id": metric["junction_id"],
        "congestion_level": level,
        "selected_plan": PLANS[level],
        "reason": reason,

        # Komut henüz SUMO tarafından uygulanmadı.
        # Gerçek uygulama bilgisi Bridge tarafından
        # ayrıca raporlanmalıdır.
        "applied_ts": None,
        "e2e_latency_ms": None
    }


# --------------------------------------------------
# DECISION ENGINE
# --------------------------------------------------

def process_metric(metric, producer):

    required_fields = [
        "window_end",
        "run_id",
        "junction_id",
        "avg_queue_length",
        "avg_waiting_time"
    ]

    for field in required_fields:
        if field not in metric or metric[field] is None:
            logger.warning(
                "Eksik alan nedeniyle mesaj atland?: %s", field
            )
            return

    run_id = str(metric["run_id"])
    junction_id = str(metric["junction_id"])
    window_end = str(metric["window_end"])

    queue_length = float(metric["avg_queue_length"])
    waiting_time = float(metric["avg_waiting_time"])

    # Her sim?lasyon ko?usu ve kav?ak i?in ayr? durum tutulur.
    state_key = f"{run_id}|{junction_id}"

    state = junction_states.setdefault(
        state_key, JunctionState()
    )

    # Ayn? veya daha eski pencere tekrar i?lenmez.
    if (
        state.last_window_end is not None
        and window_end <= state.last_window_end
    ):
        logger.debug(
            "%s: Tekrarlanan/eski pencere atland?: %s",
            state_key,
            window_end
        )
        return

    state.last_window_end = window_end

    target_level = classify_traffic(
        queue_length,
        waiting_time
    )

    target_level = apply_hysteresis(
        target_level,
        state.current_level,
        queue_length,
        waiting_time
    )

    if target_level == state.current_level:
        state.candidate_level = None
        state.consecutive_windows = 0
        return

    # Ayn? aday seviyenin ard???k benzersiz pencerelerini say.
    if state.candidate_level == target_level:
        state.consecutive_windows += 1
    else:
        state.candidate_level = target_level
        state.consecutive_windows = 1

    required_windows = get_required_windows(target_level)

    if state.consecutive_windows < required_windows:
        logger.info(
            "%s: %s aday? (%s/%s pencere)",
            state_key,
            target_level,
            state.consecutive_windows,
            required_windows
        )
        return

    # Minimum kontrol aral???.
    now = time.monotonic()

    if (
        state.last_command_time > 0
        and now - state.last_command_time < MIN_CONTROL_INTERVAL
    ):
        logger.info(
            "%s: Minimum kontrol aral??? nedeniyle bekleniyor.",
            state_key
        )
        return

    reason = (
        f"consecutive_{target_level.lower()}_windows_reached"
    )

    command = create_command(
        metric,
        target_level,
        reason
    )

    try:
        future = producer.send(
            OUTPUT_TOPIC,
            key=junction_id.encode("utf-8"),
            value=command
        )

        future.get(timeout=10)

        state.current_level = target_level
        state.candidate_level = None
        state.consecutive_windows = 0
        state.last_command_time = time.monotonic()

        logger.info(
            "KARAR G?NDER?LD? | Ko?u: %s | Kav?ak: %s | "
            "Seviye: %s | Plan: %s",
            run_id,
            junction_id,
            target_level,
            PLANS[target_level]
        )

    except KafkaError:
        logger.exception(
            "%s i?in Kafka komutu g?nderilemedi.",
            state_key
        )


# --------------------------------------------------
# SHUTDOWN
# --------------------------------------------------

def shutdown(signum, frame):
    global RUNNING
    RUNNING = False
    logger.info("Karar servisi kapatılıyor...")


signal.signal(signal.SIGINT, shutdown)
signal.signal(signal.SIGTERM, shutdown)


# --------------------------------------------------
# MAIN
# --------------------------------------------------

def main():

    logger.info("Karar servisi başlatılıyor...")
    logger.info("Kafka: %s", KAFKA_BOOTSTRAP)
    logger.info("Girdi: %s", INPUT_TOPIC)
    logger.info("Çıktı: %s", OUTPUT_TOPIC)

    consumer = KafkaConsumer(
        INPUT_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=CONSUMER_GROUP,
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=lambda value: json.loads(
            value.decode("utf-8")
        )
    )

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda value: json.dumps(
            value,
            ensure_ascii=False
        ).encode("utf-8")
    )

    try:
        logger.info("Kafka mesajları dinleniyor...")

        while RUNNING:
            records = consumer.poll(
                timeout_ms=1000,
                max_records=100
            )

            for messages in records.values():
                for message in messages:
                    try:
                        process_metric(
                            message.value,
                            producer
                        )
                    except (ValueError, TypeError, KeyError):
                        logger.exception(
                            "Mesaj işlenirken veri hatası oluştu."
                        )

    finally:
        consumer.close()
        producer.flush()
        producer.close()

        logger.info("Karar servisi durduruldu.")


if __name__ == "__main__":
    main()
