import csv
import json
import xml.etree.ElementTree as ET
from pathlib import Path
from statistics import mean


PROJECT_ROOT = Path(__file__).resolve().parents[1]
RESULTS_DIR = PROJECT_ROOT / "experiments" / "results"
OUTPUT_FILE = PROJECT_ROOT / "experiments" / "traffic_metrics_report.csv"


def read_tripinfo(path):
    tree = ET.parse(path)
    root = tree.getroot()

    vehicles = []

    for vehicle in root.findall("tripinfo"):
        duration = float(vehicle.get("duration", 0))
        waiting_time = float(vehicle.get("waitingTime", 0))
        time_loss = float(vehicle.get("timeLoss", 0))
        route_length = float(vehicle.get("routeLength", 0))
        waiting_count = float(vehicle.get("waitingCount", 0))

        vehicles.append({
            "duration": duration,
            "waiting_time": waiting_time,
            "time_loss": time_loss,
            "route_length": route_length,
            "waiting_count": waiting_count,
        })

    return vehicles


def read_summary(path):
    tree = ET.parse(path)
    root = tree.getroot()

    samples = []

    for step in root.findall(".//step"):
        halting = step.get("halting")

        if halting is None:
            continue

        samples.append({
            "time": float(step.get("time", 0)),
            "halting": float(halting),
        })

    return samples


def calculate_metrics(run_dir):
    metadata_path = run_dir / "run_metadata.json"
    tripinfo_path = run_dir / "tripinfo.xml"
    summary_path = run_dir / "summary.xml"

    if not metadata_path.exists():
        print(f"[ATLANDI] Metadata bulunamadi: {run_dir.name}")
        return None

    if not tripinfo_path.exists() or not summary_path.exists():
        print(f"[ATLANDI] XML ciktisi eksik: {run_dir.name}")
        return None

    with metadata_path.open("r", encoding="utf-8") as file:
        metadata = json.load(file)

    if metadata.get("status") != "completed":
        print(f"[ATLANDI] Tamamlanmamis kosu: {run_dir.name}")
        return None

    vehicles = read_tripinfo(tripinfo_path)
    summary = read_summary(summary_path)

    completed_count = len(vehicles)
    simulation_end = float(metadata["simulation_end_seconds"])

    if simulation_end <= 0:
        raise ValueError(f"Gecersiz simulasyon suresi: {run_dir.name}")

    total_duration = sum(v["duration"] for v in vehicles)
    total_distance = sum(v["route_length"] for v in vehicles)

    weighted_speed = (
        total_distance / total_duration * 3.6
        if total_duration > 0 else 0
    )

    mean_waiting = (
        mean(v["waiting_time"] for v in vehicles)
        if vehicles else 0
    )

    mean_travel = (
        mean(v["duration"] for v in vehicles)
        if vehicles else 0
    )

    mean_time_loss = (
        mean(v["time_loss"] for v in vehicles)
        if vehicles else 0
    )

    mean_route_length = (
        mean(v["route_length"] for v in vehicles)
        if vehicles else 0
    )

    mean_stops = (
        mean(v["waiting_count"] for v in vehicles)
        if vehicles else 0
    )

    halting_values = [sample["halting"] for sample in summary]

    mean_halting = mean(halting_values) if halting_values else 0
    peak_halting = max(halting_values) if halting_values else 0

    throughput = completed_count / simulation_end * 3600

    return {
        "run_id": metadata.get("run_id", run_dir.name),
        "scenario": metadata.get("scenario", ""),
        "control_mode": metadata.get("control_mode", ""),
        "seed": metadata.get("seed", ""),
        "simulation_end_seconds": simulation_end,
        "completed_vehicles": completed_count,
        "throughput_vehicles_per_hour": round(throughput, 3),
        "mean_waiting_time_seconds": round(mean_waiting, 3),
        "mean_travel_time_seconds": round(mean_travel, 3),
        "mean_time_loss_seconds": round(mean_time_loss, 3),
        "mean_route_length_meters": round(mean_route_length, 3),
        "weighted_average_speed_kmh": round(weighted_speed, 3),
        "mean_stops_per_vehicle": round(mean_stops, 3),
        "mean_network_halting_vehicles": round(mean_halting, 3),
        "peak_network_halting_vehicles": round(peak_halting, 3),
        "summary_sample_count": len(summary),
    }


def main():
    if not RESULTS_DIR.exists():
        raise FileNotFoundError(
            f"Deney sonuclari klasoru bulunamadi: {RESULTS_DIR}"
        )

    rows = []

    run_dirs = sorted(
        path for path in RESULTS_DIR.iterdir()
        if path.is_dir()
    )

    for run_dir in run_dirs:
        try:
            result = calculate_metrics(run_dir)

            if result is not None:
                rows.append(result)
                print(
                    f"[OK] {result['run_id']} | "
                    f"Tamamlanan arac: {result['completed_vehicles']}"
                )

        except (ET.ParseError, OSError, ValueError, KeyError) as error:
            print(f"[HATA] {run_dir.name}: {error}")

    if not rows:
        print("Rapor olusturulamadi: analiz edilebilir kosu bulunamadi.")
        return

    fieldnames = list(rows[0].keys())

    with OUTPUT_FILE.open(
        "w",
        newline="",
        encoding="utf-8-sig",
    ) as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    print("\n" + "=" * 65)
    print("TRAFIK METRIKLERI RAPORU OLUSTURULDU")
    print(f"Analiz edilen kosu: {len(rows)}")
    print(f"CSV: {OUTPUT_FILE}")
    print("=" * 65)

    print(
        "\nNot: Halting metrikleri SUMO summary.xml dosyasindaki "
        "ag genelindeki duraklayan arac sayisini ifade eder; "
        "kavsak bazli kuyruk uzunlugu degildir."
    )


if __name__ == "__main__":
    main()
