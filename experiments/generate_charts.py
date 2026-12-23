import csv
from collections import defaultdict
from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np

BASE_DIR = Path(__file__).resolve().parent
INPUT_CSV = BASE_DIR / "traffic_metrics_report.csv"
CHARTS_DIR = BASE_DIR / "charts"
SUMMARY_CSV = BASE_DIR / "comparison_summary.csv"

SCENARIO_ORDER = ["normal", "demand_surge", "lane_capacity_reduction"]
SCENARIO_LABELS = {
    "normal": "Normal Akış",
    "demand_surge": "Ani Talep Artışı",
    "lane_capacity_reduction": "Şerit Kapasite Düşüşü",
}

METRICS = [
    (
        "mean_waiting_time_seconds",
        "Ortalama Bekleme Süresi (sn)",
        "waiting_time_comparison.png",
    ),
    (
        "mean_travel_time_seconds",
        "Ortalama Seyahat Süresi (sn)",
        "travel_time_comparison.png",
    ),
    (
        "mean_network_halting_vehicles",
        "Ortalama Duraklayan Araç Sayısı (araç)",
        "halting_vehicles_comparison.png",
    ),
    (
        "mean_stops_per_vehicle",
        "Araç Başına Ortalama Duruş Sayısı",
        "stops_per_vehicle_comparison.png",
    ),
    (
        "weighted_average_speed_kmh",
        "Ağırlıklı Ortalama Hız (km/sa)",
        "average_speed_comparison.png",
    ),
    (
        "throughput_vehicles_per_hour",
        "Throughput (araç/saat)",
        "throughput_comparison.png",
    ),
]


def load_aggregated_data():
    grouped = defaultdict(lambda: defaultdict(list))

    with INPUT_CSV.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            key = (row["scenario"], row["control_mode"])
            for metric_col, _, _ in METRICS:
                grouped[key][metric_col].append(float(row[metric_col]))

    means = {}
    for key, metric_values in grouped.items():
        means[key] = {
            col: sum(vals) / len(vals) for col, vals in metric_values.items()
        }
    return means


def save_summary_csv(means):
    rows = []
    for scenario in SCENARIO_ORDER:
        for col, label, _ in METRICS:
            fixed_val = means[(scenario, "fixed_time")][col]
            adaptive_val = means[(scenario, "adaptive")][col]
            pct_change = ((adaptive_val - fixed_val) / fixed_val) * 100.0
            rows.append(
                {
                    "scenario": scenario,
                    "metric": col,
                    "metric_label": label,
                    "fixed_time_mean": round(fixed_val, 3),
                    "adaptive_mean": round(adaptive_val, 3),
                    "percent_change_vs_fixed": round(pct_change, 2),
                }
            )

    with SUMMARY_CSV.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=[
                "scenario",
                "metric",
                "metric_label",
                "fixed_time_mean",
                "adaptive_mean",
                "percent_change_vs_fixed",
            ],
        )
        writer.writeheader()
        writer.writerows(rows)


def generate_bar_chart(means, col, ylabel, filename):
    labels = [SCENARIO_LABELS[s] for s in SCENARIO_ORDER]
    fixed_vals = [means[(s, "fixed_time")][col] for s in SCENARIO_ORDER]
    adaptive_vals = [means[(s, "adaptive")][col] for s in SCENARIO_ORDER]

    x = np.arange(len(labels))
    width = 0.35

    fig, ax = plt.subplots(figsize=(8, 5))
    bars_fixed = ax.bar(
        x - width / 2, fixed_vals, width, label="Sabit Zamanlı", color="#2b5c8f"
    )
    bars_adaptive = ax.bar(
        x + width / 2, adaptive_vals, width, label="Adaptif (Eşik Tabanlı)", color="#d96b27"
    )

    ax.set_ylabel(ylabel)
    ax.set_title(f"{ylabel}\n(Sabit Zamanlı vs Adaptif — 3 Seed Ortalaması)")
    ax.set_xticks(x)
    ax.set_xticklabels(labels)
    ax.legend()
    ax.grid(axis="y", linestyle="--", alpha=0.5)

    for bars in (bars_fixed, bars_adaptive):
        for bar in bars:
            h = bar.get_height()
            ax.annotate(
                f"{h:.2f}",
                xy=(bar.get_x() + bar.get_width() / 2, h),
                xytext=(0, 3),
                textcoords="offset points",
                ha="center",
                va="bottom",
                fontsize=9,
            )

    fig.tight_layout()
    fig.savefig(CHARTS_DIR / filename, dpi=150)
    plt.close(fig)


def main():
    CHARTS_DIR.mkdir(parents=True, exist_ok=True)
    means = load_aggregated_data()
    save_summary_csv(means)

    for col, ylabel, filename in METRICS:
        generate_bar_chart(means, col, ylabel, filename)

    print(f"[OK] Özet tablo kaydedildi: {SUMMARY_CSV}")
    print(f"[OK] {len(METRICS)} grafik oluşturuldu: {CHARTS_DIR}")


if __name__ == "__main__":
    main()