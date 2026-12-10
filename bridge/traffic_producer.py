import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv
from kafka import KafkaProducer

# Proje yolları
PROJECT_ROOT = Path(__file__).resolve().parents[1]
SUMO_DIR = PROJECT_ROOT / "sumo" / "ankara"
NETWORK_FILE = SUMO_DIR / "ankara.net.xml"
ROUTE_FILE = SUMO_DIR / "ankara.rou.xml"

# Ortam değişkenleri
load_dotenv(PROJECT_ROOT / ".env")

KAFKA_BOOTSTRAP = os.getenv(
    "KAFKA_EXTERNAL_BOOTSTRAP", "localhost:29092"
)
TOPIC_RAW = os.getenv("TOPIC_RAW_TRAFFIC", "traffic.raw")

# SUMO Python araçları
SUMO_HOME = os.getenv("SUMO_HOME")
if not SUMO_HOME:
    raise RuntimeError(
        "SUMO_HOME tanimli degil. SUMO kurulum yolunu ayarlayin."
    )

SUMO_TOOLS = Path(SUMO_HOME) / "tools"
sys.path.insert(0, str(SUMO_TOOLS))

import traci
import sumolib

# Hedef kavşaklar ve bunların trafik ışığı program kimlikleri
JUNCTIONS = {
    "cluster_4622053955_4622053956_4622053957_4622053958":
        "cluster_4622053955_4622053956_4622053957_4622053958",

    "cluster_12862006207_305208272_4622053966_4622053968_#1more":
        "cluster_12862006207_305208272_4622053966_4622053968_#1more",

    "cluster_112076622_4661050665_4661051801_4661051803_#2more":
        "joinedS_cluster_112076622_4661050665_4661051801_4661051803_#2more_cluster_311549109_4661050670",
}

SAMPLE_INTERVAL = 5
SIMULATION_END = 3600
SEED = 42
SCENARIO = "normal"
CONTROL_MODE = "fixed_time"


def get_incoming_lanes(tls_id):
    """Trafik ışığı tarafından kontrol edilen giriş şeritlerini bulur."""
    controlled_links = traci.trafficlight.getControlledLinks(tls_id)

    lanes = set()

    for signal_group in controlled_links:
        for link in signal_group:
            incoming_lane = link[0]
            if incoming_lane:
                lanes.add(incoming_lane)

    return sorted(lanes)


def collect_metrics(junction_id, tls_id, incoming_lanes, run_id):
    """Bir kavşak için anlık trafik göstergelerini hesaplar."""
    vehicle_ids = set()
    queue_length = 0
    occupancy_values = []

    for lane_id in incoming_lanes:
        lane_vehicles = traci.lane.getLastStepVehicleIDs(lane_id)
        vehicle_ids.update(lane_vehicles)

        queue_length += traci.lane.getLastStepHaltingNumber(lane_id)
        occupancy_values.append(
            traci.lane.getLastStepOccupancy(lane_id)
        )

    waiting_times = []
    speeds = []

    for vehicle_id in vehicle_ids:
        waiting_times.append(
            traci.vehicle.getWaitingTime(vehicle_id)
        )
        speeds.append(
            traci.vehicle.getSpeed(vehicle_id)
        )

    avg_waiting_time = (
        sum(waiting_times) / len(waiting_times)
        if waiting_times else 0.0
    )

    avg_speed = (
        sum(speeds) / len(speeds)
        if speeds else 0.0
    )

    avg_occupancy = (
        sum(occupancy_values) / len(occupancy_values) / 100.0
        if occupancy_values else 0.0
    )

    return {
        "event_ts": datetime.now(timezone.utc).isoformat(),
        "sim_time": traci.simulation.getTime(),
        "run_id": run_id,
        "scenario": SCENARIO,
        "control_mode": CONTROL_MODE,
        "seed": SEED,
        "junction_id": junction_id,
        "queue_length": queue_length,
        "avg_waiting_time": avg_waiting_time,
        "avg_speed": avg_speed,
        "occupancy": avg_occupancy,
        "vehicle_count": len(vehicle_ids),
        "active_plan": traci.trafficlight.getProgram(tls_id),
    }


def main():
    if not NETWORK_FILE.exists():
        raise FileNotFoundError(f"SUMO agi bulunamadi: {NETWORK_FILE}")

    if not ROUTE_FILE.exists():
        raise FileNotFoundError(f"Rota dosyasi bulunamadi: {ROUTE_FILE}")

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        retries=5,
    )

    sumo_started = False

    run_id = datetime.now(timezone.utc).strftime(
        "ankara_normal_%Y%m%d_%H%M%S"
    )

    try:
        sumo_binary = sumolib.checkBinary("sumo")

        sumo_command = [
            sumo_binary,
            "-n", str(NETWORK_FILE),
            "-r", str(ROUTE_FILE),
            "--seed", str(SEED),
            "--end", str(SIMULATION_END),
            "--no-step-log", "true",
            "--duration-log.disable", "true",
        ]

        print("SUMO baslatiliyor...")
        traci.start(sumo_command)
        sumo_started = True

        available_tls = set(traci.trafficlight.getIDList())

        for junction_id, tls_id in JUNCTIONS.items():
            if tls_id not in available_tls:
                raise RuntimeError(
                    f"Trafik isigi bulunamadi: {tls_id}"
                )

        lane_mapping = {
            junction_id: get_incoming_lanes(tls_id)
            for junction_id, tls_id in JUNCTIONS.items()
        }

        for junction_id, lanes in lane_mapping.items():
            if not lanes:
                raise RuntimeError(
                    f"Kavsak icin giris seridi bulunamadi: {junction_id}"
                )

            print(f"{junction_id}: {len(lanes)} giris seridi")

        print(f"Kafka: {KAFKA_BOOTSTRAP}")
        print(f"Topic: {TOPIC_RAW}")
        print("Trafik verisi gonderimi basladi.")

        next_sample_time = 0

        while (
            traci.simulation.getTime() < SIMULATION_END
            and traci.simulation.getMinExpectedNumber() > 0
        ):
            traci.simulationStep()
            sim_time = traci.simulation.getTime()

            if sim_time >= next_sample_time:
                for junction_id, tls_id in JUNCTIONS.items():
                    message = collect_metrics(
                        junction_id,
                        tls_id,
                        lane_mapping[junction_id],
                        run_id,
                    )

                    producer.send(TOPIC_RAW, message).get(timeout=10)

                    print(
                        f"[{sim_time:.0f}s] "
                        f"{junction_id} | "
                        f"Kuyruk: {message['queue_length']} | "
                        f"Arac: {message['vehicle_count']} | "
                        f"Bekleme: {message['avg_waiting_time']:.2f}s"
                    )

                next_sample_time += SAMPLE_INTERVAL

        producer.flush()
        print("Simulasyon tamamlandi. Kafka mesajlari gonderildi.")

    finally:
        if sumo_started:
            traci.close()

        producer.close()


if __name__ == "__main__":
    main()
