import csv
import argparse
import json
import os
import hashlib
from datetime import datetime, timezone
import traci
from sim_bridge import build_sumo_cmd, load_params, parse_tripinfo, calculate_edge_queue


def run_single(corridor_cfg, scenario_file, seed, duration_sec, warmup_sec, fixed_plan=None):
    tripinfo_path = os.path.join(
        "results",
        "tripinfo",
        f"{scenario_file.replace('.rou.xml', '')}_{fixed_plan or corridor_cfg['baseline_program']}_seed_{seed}.xml",
    )
    sumo_cmd = build_sumo_cmd(
        corridor_cfg,
        scenario_file,
        seed,
        use_gui=False,
        end_sec=duration_sec,
        tripinfo_path=tripinfo_path,
    )
    traci.start(sumo_cmd)

    tls_ids = corridor_cfg["tls_ids"]
    junction_edges = corridor_cfg["junction_edges"]
    baseline_program = fixed_plan or corridor_cfg["baseline_program"]

    for tls_id in tls_ids:
        traci.trafficlight.setProgram(tls_id, baseline_program)

    all_edges = []
    for roles in junction_edges.values():
        for edge_list in roles.values():
            all_edges.extend(edge_list)

    step = 0
    wait_samples = []
    waiting_vehicle_seconds = 0.0
    waiting_vehicle_count = 0
    speed_samples = []
    halting_samples = []
    queue_vehicle_samples = []
    queue_length_samples = []

    try:
        while traci.simulation.getMinExpectedNumber() > 0 and step < duration_sec:
            traci.simulationStep()
            step += 1
            if step <= warmup_sec:
                continue

            for edge_id in all_edges:
                veh = int(traci.edge.getLastStepVehicleNumber(edge_id))
                halting = int(traci.edge.getLastStepHaltingNumber(edge_id))
                queue_count, queue_length_m = calculate_edge_queue(edge_id)
                speed = float(traci.edge.getLastStepMeanSpeed(edge_id))
                total_wait = float(traci.edge.getWaitingTime(edge_id))

                halting_samples.append(halting)
                queue_vehicle_samples.append(queue_count)
                queue_length_samples.append(queue_length_m)
                speed_samples.append(speed)
                if veh > 0:
                    avg_wait = total_wait / veh
                    wait_samples.append(avg_wait)
                    waiting_vehicle_seconds += total_wait
                    waiting_vehicle_count += veh
    finally:
        traci.close()

    trip_metrics = parse_tripinfo(tripinfo_path, warmup_sec)
    measured_duration = max(duration_sec - warmup_sec, 1)
    throughput_vph = trip_metrics["completed_vehicles"] * 3600.0 / measured_duration

    return {
        "avg_waiting_sec": round(sum(wait_samples) / len(wait_samples), 3) if wait_samples else 0.0,
        "weighted_waiting_sec": round(waiting_vehicle_seconds / waiting_vehicle_count, 3) if waiting_vehicle_count else 0.0,
        "avg_speed_ms": round(sum(speed_samples) / len(speed_samples), 3) if speed_samples else 0.0,
        "avg_halting_veh": round(sum(halting_samples) / len(halting_samples), 3) if halting_samples else 0.0,
        "avg_queue_vehicles": round(sum(queue_vehicle_samples) / len(queue_vehicle_samples), 3) if queue_vehicle_samples else 0.0,
        "avg_queue_length_m": round(sum(queue_length_samples) / len(queue_length_samples), 3) if queue_length_samples else 0.0,
        "measurement_start_sec": warmup_sec,
        "measurement_end_sec": duration_sec,
        "fixed_plan": baseline_program,
        "avg_travel_time_sec": trip_metrics["avg_travel_time_sec"],
        "completed_vehicles": trip_metrics["completed_vehicles"],
        "throughput_vph": round(throughput_vph, 3),
        "avg_stop_count": trip_metrics["avg_stop_count"],
        "total_stop_count": trip_metrics["total_stop_count"],
        "tripinfo_path": tripinfo_path,
    }


def main():
    parser = argparse.ArgumentParser(description="Gebze basit/sabit plan baseline koşucusu")
    parser.add_argument(
        "--plan",
        default=None,
        choices=["dengeli", "ana_cadde", "yan_yol"],
        help="Tüm senaryo/seed koşularında kullanılacak sabit plan",
    )
    args = parser.parse_args()

    params = load_params("shared/params.json")
    corridor_id = params["active_corridor"]
    corridor_cfg = params["corridors"][corridor_id]
    sim_cfg = params["simulation"]

    os.makedirs("results", exist_ok=True)
    out_csv = "results/baseline_results.csv"

    route_manifest = {}
    route_dir = os.path.dirname(corridor_cfg["sumocfg_path"])
    for scenario in sim_cfg["scenarios"]:
        route_path = os.path.join(route_dir, scenario)
        with open(route_path, "rb") as route_file:
            route_manifest[scenario] = {
                "sha256": hashlib.sha256(route_file.read()).hexdigest(),
                "path": route_path.replace("\\", "/"),
            }

    manifest = {
        "protocol": "fixed_vs_adaptive_fair_comparison",
        "corridor_id": corridor_id,
        "scenario_routes": route_manifest,
        "seeds": sim_cfg["seeds"],
        "duration_sec": sim_cfg["duration_sec"],
        "warmup_sec": sim_cfg["warmup_sec"],
        "publish_interval_steps": sim_cfg.get("publish_interval_steps", 1),
        "initial_tls_plan": corridor_cfg["baseline_program"],
        "fixed_plans": ["dengeli"],
        "adaptive_method": "threshold_based",
        "repeats_per_scenario": len(sim_cfg["seeds"]),
        "created_at": datetime.now(tz=timezone.utc).isoformat(),
    }
    with open("results/experiment_manifest.json", "w", encoding="utf-8") as manifest_file:
        json.dump(manifest, manifest_file, indent=2, ensure_ascii=False)

    rows = []
    for scenario in sim_cfg["scenarios"]:
        scenario_name = scenario.replace(".rou.xml", "")
        for seed in sim_cfg["seeds"]:
            print(f"[KOSULUYOR] {corridor_id} | {scenario_name} | seed={seed} ...")
            metrics = run_single(
                corridor_cfg,
                scenario,
                seed,
                sim_cfg["duration_sec"],
                sim_cfg["warmup_sec"],
                args.plan,
            )
            row = {
                "corridor_id": corridor_id,
                "mode": "baseline",
                "scenario": scenario_name,
                "seed": seed,
                **metrics,
            }
            rows.append(row)
            print(
                f"   -> Bekleme: {row['avg_waiting_sec']}s "
                f"| Agirlikli: {row['weighted_waiting_sec']}s "
                f"| Hiz: {row['avg_speed_ms']}m/s "
                f"| Duran: {row['avg_halting_veh']}"
            )

    with open(out_csv, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)

    experiment_csv = "results/experiment_results.csv"
    experiment_fields = [
        "run_id", "corridor_id", "mode", "scenario", "seed", "duration_sec",
        "measurement_start_sec", "fixed_plan", "adaptive_plan",
        "avg_waiting_sec", "weighted_waiting_sec", "avg_travel_time_sec",
        "completed_vehicles", "throughput_vph", "avg_queue_vehicles",
        "avg_queue_length_m", "avg_stop_count", "total_stop_count",
        "teleport_count", "applied_commands", "avg_pipeline_latency_ms",
    ]
    existing_rows = []
    if os.path.exists(experiment_csv):
        with open(experiment_csv, "r", newline="", encoding="utf-8") as f:
            existing_rows = list(csv.DictReader(f))
    with open(experiment_csv, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=experiment_fields)
        writer.writeheader()
        for row in existing_rows:
            writer.writerow({key: row.get(key, "") for key in experiment_fields})
        for row in rows:
            writer.writerow({
                "run_id": f"baseline_{row['scenario']}_{row['seed']}",
                "corridor_id": row["corridor_id"],
                "mode": "baseline",
                "scenario": row["scenario"],
                "seed": row["seed"],
                "duration_sec": row["measurement_end_sec"],
                "measurement_start_sec": row["measurement_start_sec"],
                "fixed_plan": row["fixed_plan"],
                "adaptive_plan": "",
                "avg_waiting_sec": row["avg_waiting_sec"],
                "weighted_waiting_sec": row["weighted_waiting_sec"],
                "avg_travel_time_sec": row["avg_travel_time_sec"],
                "completed_vehicles": row["completed_vehicles"],
                "throughput_vph": row["throughput_vph"],
                "avg_queue_vehicles": row["avg_queue_vehicles"],
                "avg_queue_length_m": row["avg_queue_length_m"],
                "avg_stop_count": row["avg_stop_count"],
                "total_stop_count": row["total_stop_count"],
                "teleport_count": 0,
                "applied_commands": 0,
                "avg_pipeline_latency_ms": 0,
            })

    print(f"\n[TAMAMLANDI] Tum baseline sonuclari kaydedildi: {out_csv}")


if __name__ == "__main__":
    main()