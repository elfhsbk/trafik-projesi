import argparse
import copy
import xml.etree.ElementTree as ET
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
SUMO_DIR = PROJECT_ROOT / "sumo" / "ankara"
OUTPUT_DIR = PROJECT_ROOT / "experiments" / "scenario_files"

BASE_ROUTE = SUMO_DIR / "ankara.rou.xml"
BASE_NETWORK = SUMO_DIR / "ankara.net.xml"

CAPACITY_EDGE_ID = "193200378#3"
CAPACITY_LANE_ID = "193200378#3_0"
REDUCED_SPEED = 6.945


def write_xml(tree, output_path):
    output_path.parent.mkdir(parents=True, exist_ok=True)

    try:
        ET.indent(tree, space="    ")
    except AttributeError:
        pass

    tree.write(
        output_path,
        encoding="utf-8",
        xml_declaration=True,
    )


def prepare_normal():
    output = OUTPUT_DIR / "normal"
    output.mkdir(parents=True, exist_ok=True)

    route_target = output / "ankara.rou.xml"
    network_target = output / "ankara.net.xml"

    # Orijinal dosyaları senaryo klasörüne kopyala.
    route_target.write_bytes(BASE_ROUTE.read_bytes())
    network_target.write_bytes(BASE_NETWORK.read_bytes())

    return route_target, network_target


def prepare_demand_surge(simulation_end):
    tree = ET.parse(BASE_ROUTE)
    root = tree.getroot()

    midpoint = simulation_end / 2
    original_vehicles = list(root.findall("vehicle"))

    added = 0

    for vehicle in original_vehicles:
        depart_text = vehicle.get("depart")

        if depart_text is None:
            continue

        depart = float(depart_text)

        # İlk yarıda başlayan araçların rotalarını
        # ikinci yarıda tekrar kullan.
        if depart < midpoint:
            cloned = copy.deepcopy(vehicle)
            cloned.set("id", f"surge_{vehicle.get('id')}")
            cloned.set("depart", f"{depart + midpoint:.2f}")

            root.append(cloned)
            added += 1

    output = OUTPUT_DIR / "demand_surge"
    route_target = output / "ankara.rou.xml"
    network_target = output / "ankara.net.xml"

    write_xml(tree, route_target)
    network_target.write_bytes(BASE_NETWORK.read_bytes())

    print(f"Talep artisi: {added} ek arac olusturuldu.")
    print(f"Toplam arac: {len(root.findall('vehicle'))}")

    return route_target, network_target


def prepare_capacity_reduction():
    tree = ET.parse(BASE_NETWORK)
    root = tree.getroot()

    target_lane = None

    for lane in root.iter("lane"):
        if lane.get("id") == CAPACITY_LANE_ID:
            target_lane = lane
            break

    if target_lane is None:
        raise RuntimeError(
            f"Kapasite senaryosu seridi bulunamadi: {CAPACITY_LANE_ID}"
        )

    original_speed = float(target_lane.get("speed"))
    target_lane.set("speed", str(REDUCED_SPEED))

    output = OUTPUT_DIR / "lane_capacity_reduction"
    output.mkdir(parents=True, exist_ok=True)

    route_target = output / "ankara.rou.xml"
    network_target = output / "ankara.net.xml"

    route_target.write_bytes(BASE_ROUTE.read_bytes())
    write_xml(tree, network_target)

    print(
        f"Kapasite azalmasi: {CAPACITY_LANE_ID} "
        f"hizi {original_speed} -> {REDUCED_SPEED} m/s"
    )

    return route_target, network_target


def main():
    parser = argparse.ArgumentParser(
        description="SUMO deney senaryosu dosyalarini hazirlar."
    )
    parser.add_argument(
        "--simulation-end",
        type=int,
        default=3600,
        help="Simulasyon suresi (saniye). Varsayilan: 3600",
    )
    args = parser.parse_args()

    if args.simulation_end <= 0:
        parser.error("--simulation-end pozitif olmalidir.")

    if not BASE_ROUTE.exists():
        raise FileNotFoundError(BASE_ROUTE)

    if not BASE_NETWORK.exists():
        raise FileNotFoundError(BASE_NETWORK)

    print("Senaryo dosyalari hazirlaniyor...")
    print(f"Simulasyon suresi: {args.simulation_end} saniye")

    scenarios = {
        "normal": prepare_normal(),
        "demand_surge": prepare_demand_surge(args.simulation_end),
        "lane_capacity_reduction": prepare_capacity_reduction(),
    }

    print("\nSenaryo dosyalari hazirlandi:")

    for name, (route, network) in scenarios.items():
        print(f"\n{name}")
        print(f"  Rota: {route}")
        print(f"  Ag:   {network}")

    print("\nOrijinal SUMO dosyalari degistirilmedi.")


if __name__ == "__main__":
    main()
