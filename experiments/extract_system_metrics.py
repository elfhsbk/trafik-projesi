import csv
import os
import urllib.parse
import urllib.request
from dotenv import load_dotenv

load_dotenv()

CH_HOST = os.getenv("CLICKHOUSE_HOST", "localhost")
CH_PORT = os.getenv("CLICKHOUSE_PORT", "8123")
CH_DB = os.getenv("CLICKHOUSE_DB", "traffic_db")
CH_USER = os.getenv("CLICKHOUSE_USER", "default")
CH_PASS = os.getenv("CLICKHOUSE_PASSWORD", "traffic_pass")

BASE_URL = f"http://{CH_HOST}:{CH_PORT}/"


def query_clickhouse(sql: str) -> list[dict]:
    params = urllib.parse.urlencode({
        "database": CH_DB,
        "user": CH_USER,
        "password": CH_PASS,
        "default_format": "JSON",
    })
    req = urllib.request.Request(f"{BASE_URL}?{params}", data=sql.encode("utf-8"), method="POST")
    with urllib.request.urlopen(req, timeout=15) as resp:
        import json
        payload = json.loads(resp.read().decode("utf-8"))
        return payload.get("data", [])


def main():
    metrics_sql = """
    SELECT
        run_id,
        scenario,
        control_mode,
        seed,
        sum(record_count) AS total_records,
        dateDiff('second', min(window_start), max(window_end)) AS duration_sec,
        count(DISTINCT window_start) AS active_windows
    FROM traffic_db.traffic_metrics
    GROUP BY run_id, scenario, control_mode, seed
    ORDER BY run_id
    """

    latency_sql = """
    SELECT
        run_id,
        round(avg(e2e_latency_ms), 2) AS avg_e2e_latency_ms,
        round(max(e2e_latency_ms), 2) AS max_e2e_latency_ms,
        count() AS total_commands
    FROM traffic_db.signal_commands
    GROUP BY run_id
    """

    metrics_rows = query_clickhouse(metrics_sql)
    latency_map = {r["run_id"]: r for r in query_clickhouse(latency_sql)}

    out_path = os.path.join("experiments", "system_metrics_report.csv")
    fieldnames = [
        "run_id",
        "scenario",
        "control_mode",
        "seed",
        "total_records",
        "duration_sec",
        "records_per_sec",
        "stream_continuity_pct",
        "avg_e2e_latency_ms",
        "max_e2e_latency_ms",
        "total_commands",
    ]

    with open(out_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for row in metrics_rows:
            run_id = row["run_id"]
            dur = max(1, int(row["duration_sec"]))
            total_rec = int(row["total_records"])
            expected_windows = max(1, dur // 5)  # 5s slide duration
            continuity = min(100.0, round((int(row["active_windows"]) / expected_windows) * 100.0, 2))
            lat = latency_map.get(run_id, {})

            writer.writerow({
                "run_id": run_id,
                "scenario": row["scenario"],
                "control_mode": row["control_mode"],
                "seed": row["seed"],
                "total_records": total_rec,
                "duration_sec": dur,
                "records_per_sec": round(total_rec / dur, 2),
                "stream_continuity_pct": continuity,
                "avg_e2e_latency_ms": lat.get("avg_e2e_latency_ms", 0.0),
                "max_e2e_latency_ms": lat.get("max_e2e_latency_ms", 0.0),
                "total_commands": lat.get("total_commands", 0),
            })

    print(f"Sistem metrik raporu olusturuldu: {out_path} ({len(metrics_rows)} kosu)")


if __name__ == "__main__":
    main()