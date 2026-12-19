import csv
import argparse
import json
import os
import traci
from sim_bridge import build_sumo_cmd, load_params


def run_single(corridor_cfg, scenario_file, seed, duration_sec, warmup_sec, fixed_plan=None):
    sumo_cmd = build_sumo_cmd(corridor_cfg, scenario_file, seed, use_gui=False, end_sec=duration_sec)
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

    try:
        while traci.simulation.getMinExpectedNumber() > 0 and step < duration_sec:
            traci.simulationStep()
            step += 1
            if step <= warmup_sec:
                continue

            for edge_id in all_edges:
                veh = int(traci.edge.getLastStepVehicleNumber(edge_id))
                halting = int(traci.edge.getLastStepHaltingNumber(edge_id))
                speed = float(traci.edge.getLastStepMeanSpeed(edge_id))
                total_wait = float(traci.edge.getWaitingTime(edge_id))

                halting_samples.append(halting)
                speed_samples.append(speed)
                if veh > 0:
                    avg_wait = total_wait / veh
                    wait_samples.append(avg_wait)
                    waiting_vehicle_seconds += total_wait
                    waiting_vehicle_count += veh
    finally:
        traci.close()

    return {
        "avg_waiting_sec": round(sum(wait_samples) / len(wait_samples), 3) if wait_samples else 0.0,
        "weighted_waiting_sec": round(waiting_vehicle_seconds / waiting_vehicle_count, 3) if waiting_vehicle_count else 0.0,
        "avg_speed_ms": round(sum(speed_samples) / len(speed_samples), 3) if speed_samples else 0.0,
        "avg_halting_veh": round(sum(halting_samples) / len(halting_samples), 3) if halting_samples else 0.0,
        "measurement_start_sec": warmup_sec,
        "measurement_end_sec": duration_sec,
        "fixed_plan": baseline_program,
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

    print(f"\n[TAMAMLANDI] Tum baseline sonuclari kaydedildi: {out_csv}")


if __name__ == "__main__":
    main()