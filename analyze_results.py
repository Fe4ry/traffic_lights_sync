import csv
import json
import math
import os
import statistics


def mean(values):
    values = [float(value) for value in values]
    return round(sum(values) / len(values), 3) if values else 0.0


def sample_std(values):
    values = [float(value) for value in values]
    return round(statistics.stdev(values), 3) if len(values) > 1 else 0.0


def confidence95(values):
    values = [float(value) for value in values]
    if len(values) < 2:
        return 0.0
    return round(1.96 * statistics.stdev(values) / math.sqrt(len(values)), 3)


def main():
    source = "results/experiment_results.csv"
    if not os.path.exists(source):
        raise SystemExit(f"Eksik sonuç dosyası: {source}")

    with open(source, "r", newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))

    numeric_fields = [
        "avg_waiting_sec",
        "weighted_waiting_sec",
        "avg_travel_time_sec",
        "completed_vehicles",
        "throughput_vph",
        "avg_queue_vehicles",
        "avg_queue_length_m",
        "avg_stop_count",
        "total_stop_count",
        "teleport_count",
        "applied_commands",
        "avg_pipeline_latency_ms",
    ]

    grouped = {}
    for row in rows:
        key = (row["scenario"], row["mode"])
        grouped.setdefault(key, []).append(row)

    summary = []
    for (scenario, mode), items in sorted(grouped.items()):
        entry = {"scenario": scenario, "mode": mode, "run_count": len(items)}
        for field in numeric_fields:
            values = [row[field] for row in items if row.get(field) not in ("", None)]
            entry[f"{field}_mean"] = mean(values)
            entry[f"{field}_median"] = (
                round(statistics.median([float(value) for value in values]), 3)
                if values else 0.0
            )
            entry[f"{field}_std"] = sample_std(values)
            entry[f"{field}_ci95"] = confidence95(values)
        summary.append(entry)

    comparison = []
    by_scenario = {}
    for entry in summary:
        by_scenario.setdefault(entry["scenario"], {})[entry["mode"]] = entry

    for scenario, modes in sorted(by_scenario.items()):
        baseline = modes.get("baseline")
        adaptive = modes.get("dynamic")
        if not baseline or not adaptive:
            continue
        entry = {"scenario": scenario}
        for field in numeric_fields:
            fixed = baseline[f"{field}_mean"]
            dyn = adaptive[f"{field}_mean"]
            entry[f"{field}_fixed"] = fixed
            entry[f"{field}_adaptive"] = dyn
            entry[f"{field}_percent_change"] = (
                round((dyn - fixed) / fixed * 100.0, 3) if fixed != 0 else None
            )
        comparison.append(entry)

    os.makedirs("results", exist_ok=True)
    with open("results/experiment_summary.json", "w", encoding="utf-8") as f:
        json.dump({"summary": summary, "comparison": comparison}, f, indent=2, ensure_ascii=False)

    fieldnames = ["scenario", "run_count", "mode"] + [
        f"{field}_{suffix}"
        for field in numeric_fields
        for suffix in ("mean", "median", "std", "ci95")
    ]
    with open("results/experiment_summary.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for entry in summary:
            writer.writerow({key: entry.get(key, "") for key in fieldnames})

    print("[Rapor] results/experiment_summary.csv")
    print("[Rapor] results/experiment_summary.json")


if __name__ == "__main__":
    main()
