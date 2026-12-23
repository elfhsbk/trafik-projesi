import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv
from kafka import KafkaConsumer, KafkaProducer

# --------------------------------------------------
# PROJE VE ORTAM AYARLARI
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SUMO_DIR = PROJECT_ROOT / "sumo" / "ankara"
NETWORK_FILE = Path(
    os.getenv("SUMO_NETWORK_FILE", str(SUMO_DIR / "ankara.net.xml"))
)
ROUTE_FILE = Path(
    os.getenv("SUMO_ROUTE_FILE", str(SUMO_DIR / "ankara.rou.xml"))
)
SUMO_OUTPUT_DIR = os.getenv("SUMO_OUTPUT_DIR")

load_dotenv(PROJECT_ROOT / ".env")

KAFKA_BOOTSTRAP = os.getenv(
    "KAFKA_EXTERNAL_BOOTSTRAP",
    "localhost:29092",
)

TOPIC_RAW = os.getenv(
    "TOPIC_RAW_TRAFFIC",
    "traffic.raw",
)

TOPIC_COMMANDS = os.getenv(
    "TOPIC_SIGNAL_COMMANDS",
    "signal.commands",
)

SAMPLE_INTERVAL = int(
    os.getenv("SAMPLE_INTERVAL_SECONDS", "5")
)

SIMULATION_END = int(
    os.getenv("SIMULATION_END", "3600")
)

SEED = int(os.getenv("SEED", "42"))

SCENARIO = os.getenv(
    "SCENARIO",
    "normal",
)

CONTROL_MODE = os.getenv(
    "CONTROL_MODE",
    "fixed_time",
).lower()

PLAN_MEDIUM_FACTOR = float(
    os.getenv("PLAN_MEDIUM_GREEN_FACTOR", "1.25")
)

PLAN_HIGH_FACTOR = float(
    os.getenv("PLAN_HIGH_GREEN_FACTOR", "1.50")
)

REALTIME_STEP_DELAY = float(
    os.getenv("REALTIME_STEP_DELAY_SECONDS", "0")
)

RUN_ID = os.getenv("RUN_ID")

COMMAND_CONSUMER_START_TIMEOUT = int(
    os.getenv("COMMAND_CONSUMER_START_TIMEOUT_SECONDS", "15")
)

if CONTROL_MODE not in ("fixed_time", "adaptive"):
    raise ValueError(
        "CONTROL_MODE yalnizca fixed_time veya adaptive olabilir."
    )

if SAMPLE_INTERVAL <= 0 or SIMULATION_END <= 0:
    raise ValueError(
        "SAMPLE_INTERVAL_SECONDS ve SIMULATION_END pozitif olmalidir."
    )

if PLAN_MEDIUM_FACTOR <= 0 or PLAN_HIGH_FACTOR <= 0:
    raise ValueError("Plan katsayilari pozitif olmalidir.")

if REALTIME_STEP_DELAY < 0:
    raise ValueError("REALTIME_STEP_DELAY_SECONDS negatif olamaz.")

# --------------------------------------------------
# SUMO / TRACI
# --------------------------------------------------

SUMO_HOME = os.getenv("SUMO_HOME")

if not SUMO_HOME:
    raise RuntimeError(
        "SUMO_HOME tanimli degil. SUMO kurulum yolunu ayarlayin."
    )

SUMO_TOOLS = Path(SUMO_HOME) / "tools"
sys.path.insert(0, str(SUMO_TOOLS))

import traci
import sumolib

# --------------------------------------------------
# KAVŞAKLAR
# --------------------------------------------------

JUNCTIONS = {
    "cluster_4622053955_4622053956_4622053957_4622053958":
        "cluster_4622053955_4622053956_4622053957_4622053958",

    "cluster_12862006207_305208272_4622053966_4622053968_#1more":
        "cluster_12862006207_305208272_4622053966_4622053968_#1more",

    "cluster_112076622_4661050665_4661051801_4661051803_#2more":
        "joinedS_cluster_112076622_4661050665_4661051801_4661051803_#2more_cluster_311549109_4661050670",
}

VALID_PLANS = {
    "P0_NORMAL",
    "P1_MEDIUM_FLOW",
    "P2_HIGH_FLOW",
}

BASELINE_LOGICS = {}
PENDING_COMMAND_RECORDS = []

# --------------------------------------------------
# TRAFİK VERİSİ
# --------------------------------------------------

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


# --------------------------------------------------
# SİNYAL PROGRAMI YÖNETİMİ
# --------------------------------------------------

def cache_baseline_logics():
    """Başlangıçtaki sinyal programlarını saklar."""
    for junction_id, tls_id in JUNCTIONS.items():
        original_program = traci.trafficlight.getProgram(tls_id)

        logics = traci.trafficlight.getAllProgramLogics(tls_id)

        baseline = next(
            (
                logic for logic in logics
                if logic.programID == original_program
            ),
            None,
        )

        if baseline is None:
            raise RuntimeError(
                f"Baslangic sinyal programi bulunamadi: {tls_id}"
            )

        BASELINE_LOGICS[tls_id] = {
            "program_id": original_program,
            "logic": baseline,
        }

        print(
            f"[BASELINE] {junction_id} | "
            f"Program: {original_program} | "
            f"Faz sayisi: {len(baseline.phases)}",
            flush=True,
        )

def build_plan_logic(tls_id, plan_name):
    """Başlangıç programından yeni adaptif sinyal mantığı üretir."""
    baseline = BASELINE_LOGICS[tls_id]["logic"]

    if plan_name == "P1_MEDIUM_FLOW":
        green_factor = PLAN_MEDIUM_FACTOR
    elif plan_name == "P2_HIGH_FLOW":
        green_factor = PLAN_HIGH_FACTOR
    else:
        raise ValueError(f"Desteklenmeyen plan: {plan_name}")

    current_phase = traci.trafficlight.getPhase(tls_id)

    new_phases = []

    for phase in baseline.phases:
        state = phase.state

        is_green_phase = (
            ("G" in state or "g" in state)
            and "y" not in state.lower()
        )

        duration = float(phase.duration)

        if is_green_phase:
            duration *= green_factor

        new_phase = traci.trafficlight.Phase(
            duration,
            state,
            getattr(phase, "minDur", None),
            getattr(phase, "maxDur", None),
            getattr(phase, "next", ()),
            getattr(phase, "name", ""),
            getattr(phase, "earlyTarget", ""),
        )

        new_phases.append(new_phase)

    program_id = f"bridge_{plan_name}"

    return traci.trafficlight.Logic(
        program_id,
        baseline.type,
        current_phase,
        new_phases,
        getattr(baseline, "subParameter", {}),
    )


def apply_signal_plan(junction_id, tls_id, plan_name):
    """Seçilen planı ilgili trafik ışığına uygular."""
    if plan_name not in VALID_PLANS:
        raise ValueError(
            f"Gecersiz sinyal plani: {plan_name}"
        )

    baseline_program = BASELINE_LOGICS[tls_id]["program_id"]

    if plan_name == "P0_NORMAL":
        traci.trafficlight.setProgram(
            tls_id,
            baseline_program,
        )
    else:
        new_logic = build_plan_logic(tls_id, plan_name)

        traci.trafficlight.setProgramLogic(
            tls_id,
            new_logic,
        )

        traci.trafficlight.setProgram(
            tls_id,
            new_logic.programID,
        )

    active_program = traci.trafficlight.getProgram(tls_id)

    print(
        f"[SIGNAL] {junction_id} | "
        f"Plan: {plan_name} | "
        f"Aktif program: {active_program}",
        flush=True,
    )

    return active_program


# --------------------------------------------------
# KAFKA KOMUT TÜKETİMİ
# --------------------------------------------------

def create_command_consumer(run_id):
    """Adaptif mod için sinyal komutlarını dinleyen tüketiciyi oluşturur."""
    consumer = KafkaConsumer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=f"traffic-sumo-bridge-{run_id}",
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=lambda value: json.loads(
            value.decode("utf-8")
        ),
    )

    consumer.subscribe([TOPIC_COMMANDS])

    print(
        f"[KAFKA] Komut tüketicisi oluşturuldu. "
        f"Run ID: {run_id}",
        flush=True,
    )

    return consumer


def wait_for_command_consumer(consumer):
    """Partition atamasını bekler ve bu sırada gelen mesajları saklar."""
    deadline = time.monotonic() + COMMAND_CONSUMER_START_TIMEOUT

    while time.monotonic() < deadline:
        try:
            records = consumer.poll(timeout_ms=250)
        except ValueError as exc:
            print(
                f"[KAFKA] Geçici poll hatası (yeniden deneniyor): {exc}",
                flush=True,
            )
            time.sleep(0.5)
            continue

        for topic_partition, messages in records.items():
            PENDING_COMMAND_RECORDS.extend(messages)

        assignment = consumer.assignment()

        if assignment:
            print(
                "[KAFKA] Komut tüketicisi hazır. "
                f"Partition atamasi: {assignment}",
                flush=True,
            )
            return

    raise TimeoutError(
        "Kafka komut tuketicisi belirtilen surede partition atamasi alamadi."
    )

def process_signal_commands(consumer, run_id):
    """Yeni Kafka komutlarını doğrular ve TraCI üzerinden uygular."""
    if consumer is None:
        return

    # Başlangıç kontrolünde alınmış mesajları önce işle.
    pending_records = list(PENDING_COMMAND_RECORDS)
    PENDING_COMMAND_RECORDS.clear()

    # Ardından Kafka'dan yeni mesajları al.
    records = consumer.poll(timeout_ms=100)

    new_records = []

    for topic_partition, messages in records.items():
        new_records.extend(messages)

    all_records = pending_records + new_records

    for record in all_records:
        command = record.value

        try:
            if not isinstance(command, dict):
                raise ValueError("Komut JSON nesnesi degil.")

            required_fields = (
                "run_id",
                "junction_id",
                "selected_plan",
                "command_ts",
            )

            missing_fields = [
                field for field in required_fields
                if not command.get(field)
            ]

            if missing_fields:
                raise ValueError(
                    f"Eksik komut alanlari: {missing_fields}"
                )

            command_run_id = command["run_id"]
            junction_id = command["junction_id"]
            plan_name = command["selected_plan"]

            print(
                f"[COMMAND] Alindi | "
                f"Run: {command_run_id} | "
                f"Kavsak: {junction_id} | "
                f"Plan: {plan_name}",
                flush=True,
            )

            if command_run_id != run_id:
                print(
                    "[COMMAND] Baska bir run_id icin gelen "
                    "komut yok sayildi.",
                    flush=True,
                )
                continue

            if junction_id not in JUNCTIONS:
                print(
                    f"[COMMAND] Bilinmeyen kavsak: {junction_id}",
                    flush=True,
                )
                continue

            if plan_name not in VALID_PLANS:
                print(
                    f"[COMMAND] Bilinmeyen plan: {plan_name}",
                    flush=True,
                )
                continue

            tls_id = JUNCTIONS[junction_id]

            print(
                f"[DEBUG] Kontroller gecti | "
                f"TLS: {tls_id} | Plan: {plan_name}",
                flush=True,
            )

            apply_signal_plan(
                junction_id,
                tls_id,
                plan_name,
            )

            print(
                f"[DEBUG] Plan uygulama fonksiyonu tamamlandi.",
                flush=True,
            )

        except (ValueError, TypeError, KeyError) as error:
            print(
                f"[COMMAND ERROR] {error}",
                flush=True,
            )

        except traci.TraCIException as error:
            print(
                f"[TRACI ERROR] Komut uygulanamadi: {error}",
                flush=True,
            )

        except Exception as error:
            print(
                f"[COMMAND ERROR] Beklenmeyen hata: {error}",
                flush=True,
            )

# --------------------------------------------------
# ANA SİMÜLASYON
# --------------------------------------------------

def main():
    if not NETWORK_FILE.exists():
        raise FileNotFoundError(
            f"SUMO agi bulunamadi: {NETWORK_FILE}"
        )

    if not ROUTE_FILE.exists():
        raise FileNotFoundError(
            f"Rota dosyasi bulunamadi: {ROUTE_FILE}"
        )

    run_id = RUN_ID or datetime.now(
        timezone.utc
    ).strftime(
        f"ankara_{SCENARIO}_{CONTROL_MODE}_seed{SEED}_%Y%m%d_%H%M%S"
    )

    producer = None
    consumer = None
    sumo_started = False

    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            value_serializer=lambda value: json.dumps(
                value
            ).encode("utf-8"),
            retries=5,
        )

        if CONTROL_MODE == "adaptive":
            consumer = create_command_consumer(run_id)
            wait_for_command_consumer(consumer)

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

        if SUMO_OUTPUT_DIR:
            output_dir = Path(SUMO_OUTPUT_DIR)
            output_dir.mkdir(parents=True, exist_ok=True)

            sumo_command.extend([
                "--tripinfo-output",
                str(output_dir / "tripinfo.xml"),
                "--summary-output",
                str(output_dir / "summary.xml"),
            ])

        print("SUMO baslatiliyor...", flush=True)
        print(f"Run ID: {run_id}", flush=True)
        print(f"Senaryo: {SCENARIO}", flush=True)
        print(f"Kontrol modu: {CONTROL_MODE}", flush=True)
        print(f"Seed: {SEED}", flush=True)
        print(
            f"Simulasyon bitis zamani: {SIMULATION_END}s",
            flush=True,
        )

        traci.start(sumo_command)
        sumo_started = True

        available_tls = set(
            traci.trafficlight.getIDList()
        )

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

            print(
                f"{junction_id}: {len(lanes)} giris seridi",
                flush=True,
            )

        cache_baseline_logics()

        print(f"Kafka: {KAFKA_BOOTSTRAP}", flush=True)
        print(f"Veri topic'i: {TOPIC_RAW}", flush=True)

        if consumer is not None:
            print(f"Komut topic'i: {TOPIC_COMMANDS}", flush=True)
            print(
                "Adaptif sinyal komutlari dinleniyor.",
                flush=True,
            )
        else:
            print(
                "Sabit zamanli sinyal kontrolu aktif.",
                flush=True,
            )

        next_sample_time = 0

        # Araç sayısı sıfıra inse bile simülasyon,
        # SIMULATION_END değerine kadar devam eder.
        while traci.simulation.getTime() < SIMULATION_END:
            traci.simulationStep()

            sim_time = traci.simulation.getTime()

            process_signal_commands(
                consumer,
                run_id,
            )

            if sim_time >= next_sample_time:
                for junction_id, tls_id in JUNCTIONS.items():
                    message = collect_metrics(
                        junction_id,
                        tls_id,
                        lane_mapping[junction_id],
                        run_id,
                    )

                    producer.send(
                        TOPIC_RAW,
                        message,
                    ).get(timeout=10)

                    print(
                        f"[{sim_time:.0f}s] "
                        f"{junction_id} | "
                        f"Kuyruk: {message['queue_length']} | "
                        f"Arac: {message['vehicle_count']} | "
                        f"Bekleme: "
                        f"{message['avg_waiting_time']:.2f}s | "
                        f"Plan: {message['active_plan']}",
                        flush=True,
                    )

                next_sample_time += SAMPLE_INTERVAL

            if REALTIME_STEP_DELAY > 0:
                time.sleep(REALTIME_STEP_DELAY)

        producer.flush()

        print(
            f"Simulasyon tamamlandi. Run ID: {run_id}",
            flush=True,
        )

    finally:
        if consumer is not None:
            consumer.close()

        if sumo_started:
            traci.close()

        if producer is not None:
            producer.close()


if __name__ == "__main__":
    main()