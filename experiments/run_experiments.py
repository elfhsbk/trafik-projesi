import argparse
import itertools
import json
import os
import subprocess
import sys
from datetime import datetime
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
BRIDGE_SCRIPT = PROJECT_ROOT / "bridge" / "traffic_producer.py"

SCENARIO_DIR = PROJECT_ROOT / "experiments" / "scenario_files"
RESULTS_DIR = PROJECT_ROOT / "experiments" / "results"

SCENARIOS = (
    "normal",
    "demand_surge",
    "lane_capacity_reduction",
)

CONTROL_MODES = (
    "fixed_time",
    "adaptive",
)

SEEDS = (11, 22, 33)

DEFAULT_SIMULATION_END = 3600


def build_experiment_matrix():
    return list(
        itertools.product(
            SCENARIOS,
            CONTROL_MODES,
            SEEDS,
        )
    )


def create_run_id(session_id, scenario, mode, seed):
    return f"{session_id}_{scenario}_{mode}_seed{seed}"


def prepare_run(scenario, mode, seed, session_id, simulation_end):
    run_id = create_run_id(
        session_id,
        scenario,
        mode,
        seed,
    )

    scenario_path = SCENARIO_DIR / scenario
    network_file = scenario_path / "ankara.net.xml"
    route_file = scenario_path / "ankara.rou.xml"

    if not network_file.exists():
        raise FileNotFoundError(network_file)

    if not route_file.exists():
        raise FileNotFoundError(route_file)

    output_dir = RESULTS_DIR / run_id
    output_dir.mkdir(parents=True, exist_ok=True)

    env = os.environ.copy()

    env.update({
        "RUN_ID": run_id,
        "SCENARIO": scenario,
        "CONTROL_MODE": mode,
        "SEED": str(seed),
        "SIMULATION_END": str(simulation_end),
        "SUMO_NETWORK_FILE": str(network_file),
        "SUMO_ROUTE_FILE": str(route_file),
        "SUMO_OUTPUT_DIR": str(output_dir),
    })

    metadata = {
        "run_id": run_id,
        "scenario": scenario,
        "control_mode": mode,
        "seed": seed,
        "simulation_end_seconds": simulation_end,
        "network_file": str(network_file.relative_to(PROJECT_ROOT)),
        "route_file": str(route_file.relative_to(PROJECT_ROOT)),
        "tripinfo_file": str((output_dir / "tripinfo.xml").relative_to(PROJECT_ROOT)),
        "summary_file": str((output_dir / "summary.xml").relative_to(PROJECT_ROOT)),
        "status": "prepared",
    }

    metadata_path = output_dir / "run_metadata.json"

    metadata_path.write_text(
        json.dumps(metadata, ensure_ascii=False, indent=4),
        encoding="utf-8",
    )

    return run_id, output_dir, env, metadata_path


def run_experiment(
    scenario,
    mode,
    seed,
    session_id,
    simulation_end,
):
    run_id, output_dir, env, metadata_path = prepare_run(
        scenario,
        mode,
        seed,
        session_id,
        simulation_end,
    )

    log_path = output_dir / "run.log"

    print("\n" + "=" * 70)
    print(f"RUN: {run_id}")
    print(f"Senaryo: {scenario}")
    print(f"Kontrol modu: {mode}")
    print(f"Seed: {seed}")
    print(f"Simulasyon: {simulation_end} saniye")
    print("=" * 70, flush=True)

    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    metadata["status"] = "running"
    metadata["started_at"] = datetime.now().astimezone().isoformat()

    metadata_path.write_text(
        json.dumps(metadata, ensure_ascii=False, indent=4),
        encoding="utf-8",
    )

    try:
        with log_path.open("w", encoding="utf-8") as log_file:
            process = subprocess.run(
                [
                    sys.executable,
                    str(BRIDGE_SCRIPT),
                ],
                cwd=PROJECT_ROOT,
                env=env,
                stdout=log_file,
                stderr=subprocess.STDOUT,
                check=False,
            )

        metadata["finished_at"] = datetime.now().astimezone().isoformat()
        metadata["return_code"] = process.returncode

        if process.returncode == 0:
            metadata["status"] = "completed"
            print(f"[TAMAMLANDI] {run_id}")
        else:
            metadata["status"] = "failed"
            print(f"[HATA] {run_id} | Kod: {process.returncode}")
            print(f"Log: {log_path}")

        metadata_path.write_text(
            json.dumps(metadata, ensure_ascii=False, indent=4),
            encoding="utf-8",
        )

        return process.returncode == 0

    except Exception as error:
        metadata["status"] = "failed"
        metadata["error"] = str(error)
        metadata["finished_at"] = datetime.now().astimezone().isoformat()

        metadata_path.write_text(
            json.dumps(metadata, ensure_ascii=False, indent=4),
            encoding="utf-8",
        )

        print(f"[HATA] {run_id}: {error}")
        return False


def main():
    parser = argparse.ArgumentParser(
        description="SUMO trafik deneylerini sirali olarak calistirir."
    )

    parser.add_argument(
        "--simulation-end",
        type=int,
        default=DEFAULT_SIMULATION_END,
        help="Her kosunun simulasyon suresi (saniye).",
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Test icin ilk N deneyi calistirir.",
    )

    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Deney matrisini listeler, simulasyon baslatmaz.",
    )

    parser.add_argument(
        "--continue-on-error",
        action="store_true",
        help="Bir kosu basarisiz olsa bile digerlerine devam eder.",
    )

    args = parser.parse_args()

    if args.simulation_end <= 0:
        parser.error("--simulation-end pozitif olmalidir.")

    if args.limit is not None and args.limit <= 0:
        parser.error("--limit pozitif olmalidir.")

    if not BRIDGE_SCRIPT.exists():
        raise FileNotFoundError(BRIDGE_SCRIPT)

    matrix = build_experiment_matrix()

    if args.limit is not None:
        matrix = matrix[:args.limit]

    session_id = datetime.now().strftime("%Y%m%d_%H%M%S")

    print("=" * 70)
    print("TRAFIK ADAPTIF SINYAL KONTROLU - DENEY OTOMASYONU")
    print(f"Deney sayisi: {len(matrix)}")
    print(f"Simulasyon suresi: {args.simulation_end} saniye")
    print(f"Session ID: {session_id}")
    print("=" * 70)

    for index, (scenario, mode, seed) in enumerate(matrix, start=1):
        print(
            f"{index:02d}. {scenario:25s} | {mode:10s} | seed={seed}"
        )

    if args.dry_run:
        print("\nDry-run tamamlandi. Hicbir simulasyon baslatilmadi.")
        return

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)

    completed = 0
    failed = 0

    for index, (scenario, mode, seed) in enumerate(matrix, start=1):
        print(f"\nDeney ilerlemesi: {index}/{len(matrix)}")

        success = run_experiment(
            scenario,
            mode,
            seed,
            session_id,
            args.simulation_end,
        )

        if success:
            completed += 1
        else:
            failed += 1

            if not args.continue_on_error:
                print("\nHata nedeniyle deney dizisi durduruldu.")
                break

    print("\n" + "=" * 70)
    print("DENEY OTURUMU SONUCU")
    print(f"Tamamlanan: {completed}")
    print(f"Basarisiz: {failed}")
    print(f"Planlanan: {len(matrix)}")
    print(f"Sonuclar: {RESULTS_DIR}")
    print("=" * 70)


if __name__ == "__main__":
    main()
