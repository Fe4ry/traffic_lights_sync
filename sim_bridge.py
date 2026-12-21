import argparse
import json
import os
import time
import urllib.request
import uuid
import traci
from kafka import KafkaConsumer, KafkaProducer


def load_params(params_path="shared/params.json"):
    with open(params_path, "r", encoding="utf-8") as f:
        return json.load(f)


def save_run_summary(
    run_id,
    corridor_id,
    scenario,
    run_mode,
    seed,
    duration_sec,
    total_events,
    applied_commands,
    avg_waiting_sec,
    weighted_waiting_sec,
    warmup_sec,
    active_plan,
    teleport_count=0,
):
    row = {
        "run_id": run_id,
        "corridor_id": corridor_id,
        "scenario": scenario,
        "run_mode": run_mode,
        "seed": int(seed),
        "duration_sec": float(duration_sec),
        "total_events": int(total_events),
        "applied_commands": int(applied_commands),
        "avg_waiting_sec": round(float(avg_waiting_sec), 2),
        "weighted_waiting_sec": round(float(weighted_waiting_sec), 2),
        "warmup_sec": int(warmup_sec),
        "active_plan": active_plan,
        "teleport_count": int(teleport_count),
    }
    url = "http://localhost:8123/?database=traffic_db&query=INSERT+INTO+simulation_runs+FORMAT+JSONEachRow"
    req = urllib.request.Request(url, data=json.dumps(row).encode("utf-8"), method="POST")
    req.add_header("X-ClickHouse-User", "default")
    req.add_header("X-ClickHouse-Key", "traffic_pass")
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            resp.read()
        print("[DB] Simülasyon özeti ClickHouse simulation_runs tablosuna kaydedildi.")
    except Exception as exc:
        print(f"[DB UYARI] simulation_runs kaydı başarısız: {exc}")


def build_sumo_cmd(corridor_cfg, scenario_file, seed, use_gui=False, end_sec=None):
    binary = "sumo-gui" if use_gui else "sumo"
    sumocfg = corridor_cfg["sumocfg_path"]
    route_path = os.path.join(os.path.dirname(sumocfg), scenario_file)

    cmd = [
        binary,
        "-c", sumocfg,
        "-r", route_path,
        "--seed", str(seed),
        "--no-step-log", "true",
        "--waiting-time-memory", "1000",
    ]
    if end_sec is not None:
        cmd.extend(["--end", str(end_sec)])
    return cmd


def main():
    parser = argparse.ArgumentParser(description="SUMO TraCI <-> Kafka Köprüsü")
    parser.add_argument("--params", default="shared/params.json", help="Ortak konfigürasyon dosyası")
    parser.add_argument("--corridor", default=None, help="Koridor ID (varsayılan: params.json active_corridor)")
    parser.add_argument("--scenario", default="senaryo_orta.rou.xml", help="Senaryo rota dosyası")
    parser.add_argument("--seed", type=int, default=42, help="Rastgelelik tohumu (seed)")
    parser.add_argument("--mode", default="dynamic", choices=["baseline", "dynamic"], help="Çalışma modu")
    parser.add_argument("--end", type=int, default=None, help="Simülasyon bitiş süresi (sn)")
    parser.add_argument("--gui", action="store_true", help="SUMO arayüzü (sumo-gui) ile çalıştır")
    parser.add_argument("--no-kafka", action="store_true", help="Kafka olmadan yerel doğrulama modunda çalıştır")
    parser.add_argument(
        "--plan",
        default=None,
        choices=["dengeli", "ana_cadde", "yan_yol"],
        help="Sabit trafik ışığı planı (baseline modu)",
    )
    args = parser.parse_args()

    run_id = f"run_{uuid.uuid4().hex[:8]}"
    params = load_params(args.params)
    corridor_id = args.corridor or params["active_corridor"]
    corridor_cfg = params["corridors"][corridor_id]
    sim_cfg = params["simulation"]
    kafka_cfg = params["kafka"]

    end_sec = args.end if args.end is not None else sim_cfg["duration_sec"]
    publish_interval = sim_cfg.get("publish_interval_steps", 1)
    scenario_name = args.scenario.replace(".rou.xml", "")
    valid_programs = set(corridor_cfg["valid_programs"])
    tls_ids = corridor_cfg["tls_ids"]
    junction_edges = corridor_cfg["junction_edges"]
    baseline_program = corridor_cfg["baseline_program"]
    warmup_sec = int(sim_cfg["warmup_sec"])
    fixed_plan = args.plan or baseline_program
    priority_plans = params["decision_thresholds"].get("scenario_priority_plans", {})
    initial_dynamic_plan = priority_plans.get(
        scenario_name,
        baseline_program,
    )

    producer = None
    consumer = None
    if not args.no_kafka:
        bootstrap = kafka_cfg["bootstrap_servers_local"]
        producer = KafkaProducer(
            bootstrap_servers=bootstrap,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )
        if args.mode == "dynamic":
            consumer = KafkaConsumer(
                kafka_cfg["topic_signal_commands"],
                bootstrap_servers=bootstrap,
                auto_offset_reset="latest",
                enable_auto_commit=True,
                consumer_timeout_ms=10,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            )

    sumo_cmd = build_sumo_cmd(corridor_cfg, args.scenario, args.seed, args.gui, end_sec)
    print(f"[BASLATILIYOR] Koridor={corridor_id} | Mod={args.mode} | Senaryo={scenario_name} | Seed={args.seed} | Kafka={'KAPALI' if args.no_kafka else 'ACIK'}")

    traci.start(sumo_cmd)

    # Kenar şerit sayılarını başlangıçta önbelleğe al
    edge_lanes = {}
    for tls_id, roles in junction_edges.items():
        for role_edges in roles.values():
            for edge_id in role_edges:
                if edge_id not in edge_lanes:
                    edge_lanes[edge_id] = traci.edge.getLaneNumber(edge_id)

    # Başlangıç planını baseline olarak ayarla
    for tls_id in tls_ids:
        traci.trafficlight.setProgram(
            tls_id,
            fixed_plan if args.mode == "baseline" else initial_dynamic_plan,
        )

    seen_commands = set()
    step = 0
    total_events = 0
    applied_commands = 0
    teleport_count = 0
    wait_samples = []
    waiting_vehicle_seconds = 0.0
    waiting_vehicle_count = 0

    try:
        while traci.simulation.getMinExpectedNumber() > 0 and step < end_sec:
            traci.simulationStep()
            step += 1
            sim_time = float(traci.simulation.getTime())
            teleport_count += int(traci.simulation.getStartingTeleportNumber())
            measured_step = sim_time > warmup_sec

            # 1) Dinamik modda Kafka'dan gelen sinyal planı komutlarını dinle ve uygula
            if consumer is not None:
                records = consumer.poll(timeout_ms=5)
                for _, messages in records.items():
                    for msg in messages:
                        cmd_data = msg.value
                        cmd_id = cmd_data.get("command_id")
                        if cmd_id in seen_commands:
                            continue
                        seen_commands.add(cmd_id)

                        if cmd_data.get("corridor_id") != corridor_id:
                            continue

                        target_tls = cmd_data.get("tls_id")
                        target_prog = cmd_data.get("target_program")

                        if target_tls in tls_ids and target_prog in valid_programs:
                            current_prog = traci.trafficlight.getProgram(target_tls)
                            if current_prog != target_prog:
                                traci.trafficlight.setProgram(target_tls, target_prog)
                                applied_commands += 1
                                print(f"[t={sim_time:.0f}s] PLAN DEGISTI -> {target_tls}: {current_prog} -> {target_prog} ({cmd_data.get('reason', '')})")

            # 2) Belirlenen adımda bir telemetri metriklerini topla ve gönder
            if step % publish_interval == 0:
                now_ms = int(time.time() * 1000)
                for tls_id in tls_ids:
                    current_prog = traci.trafficlight.getProgram(tls_id)
                    roles = junction_edges.get(tls_id, {})

                    for road_role, edge_list in roles.items():
                        for edge_id in edge_list:
                            veh_count = int(traci.edge.getLastStepVehicleNumber(edge_id))
                            halting = int(traci.edge.getLastStepHaltingNumber(edge_id))
                            mean_speed = round(float(traci.edge.getLastStepMeanSpeed(edge_id)), 3)
                            total_wait = float(traci.edge.getWaitingTime(edge_id))
                            avg_wait = round(total_wait / veh_count, 3) if veh_count > 0 else 0.0

                            if measured_step and veh_count > 0:
                                wait_samples.append(avg_wait)
                                waiting_vehicle_seconds += total_wait
                                waiting_vehicle_count += veh_count

                            payload = {
                                "run_id": run_id,
                                "corridor_id": corridor_id,
                                "run_mode": args.mode,
                                "scenario": scenario_name,
                                "event_id": f"evt_{tls_id}_{edge_id}_{int(sim_time)}",
                                "tls_id": tls_id,
                                "edge_id": edge_id,
                                "road_role": road_role,
                                "lane_count": int(edge_lanes[edge_id]),
                                "current_program": current_prog,
                                "sim_time": sim_time,
                                "event_timestamp": now_ms,
                                "vehicle_count": veh_count,
                                "halting_vehicles": halting,
                                "avg_speed_ms": mean_speed,
                                "avg_waiting_sec": avg_wait,
                            }

                            if producer is not None:
                                producer.send(kafka_cfg["topic_raw_events"], value=payload)
                            total_events += 1

            if step % 300 == 0:
                print(f"[ILERLEME] t={sim_time:.0f}s / {end_sec}s | Uretilen Olay={total_events} | Uygulanan Komut={applied_commands}")

    finally:
        if producer is not None:
            producer.flush()
            producer.close()
        if consumer is not None:
            consumer.close()
        traci.close()

        mean_wait_overall = sum(wait_samples) / len(wait_samples) if wait_samples else 0.0
        weighted_wait_overall = (
            waiting_vehicle_seconds / waiting_vehicle_count
            if waiting_vehicle_count
            else 0.0
        )
        print("\n--- SIMULASYON OZETI ---")
        print(f"Tamamlanan Sure      : {step} sn")
        print(f"Ölçüm Başlangıcı     : {warmup_sec} sn")
        print(f"Kullanılan Plan      : {fixed_plan if args.mode == 'baseline' else 'adaptif'}")
        print(f"Toplam Telemetri     : {total_events} kayit")
        print(f"Uygulanan Plan Deg.  : {applied_commands} komut")
        print(f"Teleport Sayisi      : {teleport_count} arac")
        print(f"Ortalama Bekleme     : {mean_wait_overall:.2f} sn")
        print(f"Ağırlıklı Bekleme    : {weighted_wait_overall:.2f} sn")

        if not args.no_kafka:
            save_run_summary(
                run_id=run_id,
                corridor_id=corridor_id,
                scenario=scenario_name,
                run_mode=args.mode,
                seed=args.seed,
                duration_sec=step,
                total_events=total_events,
                applied_commands=applied_commands,
                avg_waiting_sec=mean_wait_overall,
                weighted_waiting_sec=weighted_wait_overall,
                warmup_sec=warmup_sec,
                active_plan=fixed_plan if args.mode == "baseline" else "adaptif",
                teleport_count=teleport_count,
            )


if __name__ == "__main__":
    main()
