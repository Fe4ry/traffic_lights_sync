import json
import time
import urllib.request
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, LongType, StringType, StructField, StructType
)

# 1. Tek doğruluk kaynağı: shared/params.json
with open("/opt/spark-apps/shared/params.json", "r", encoding="utf-8") as f:
    PARAMS = json.load(f)

KAFKA_CFG = PARAMS["kafka"]
THRESHOLDS = PARAMS["decision_thresholds"]

print(
    "[CONFIG] "
    f"ana_thr={THRESHOLDS.get('ana_cadde_entry_threshold')} "
    f"ana_tls={sorted(set(THRESHOLDS.get('ana_cadde_tls_ids', [])))} "
    f"yan_thr={THRESHOLDS.get('yan_yol_entry_threshold')} "
    f"yan_tls={sorted(set(THRESHOLDS.get('yan_yol_tls_ids', [])))} "
    f"scenario_priority_plans={THRESHOLDS.get('scenario_priority_plans', {})}",
    flush=True,
)

# 2. sim_bridge.py telemetri şeması
TELEMETRY_SCHEMA = StructType([
    StructField("event_type", StringType(), True),
    StructField("run_id", StringType(), True),
    StructField("corridor_id", StringType(), False),
    StructField("run_mode", StringType(), True),
    StructField("scenario", StringType(), True),
    StructField("event_id", StringType(), False),
    StructField("tls_id", StringType(), False),
    StructField("edge_id", StringType(), False),
    StructField("road_role", StringType(), False),
    StructField("lane_count", IntegerType(), False),
    StructField("current_program", StringType(), False),
    StructField("sim_time", DoubleType(), False),
    StructField("event_timestamp", LongType(), True),
    StructField("event_timestamp_ms", LongType(), True),
    StructField("vehicle_count", IntegerType(), False),
    StructField("halting_vehicles", IntegerType(), False),
    StructField("queue_vehicles", IntegerType(), True),
    StructField("queue_length_m", DoubleType(), True),
    StructField("avg_speed_ms", DoubleType(), False),
    StructField("avg_waiting_sec", DoubleType(), False),
])

# 3. ClickHouse HTTP JSONEachRow yazıcısı
def insert_clickhouse(table_name: str, dict_rows: list):
    if not dict_rows:
        return
    url = f"http://clickhouse:8123/?database=traffic_db&query=INSERT+INTO+{table_name}+FORMAT+JSONEachRow"
    payload = "\n".join(json.dumps(row, default=str) for row in dict_rows).encode("utf-8")
    req = urllib.request.Request(url, data=payload, method="POST")
    req.add_header("X-ClickHouse-User", "default")
    req.add_header("X-ClickHouse-Key", "traffic_pass")
    with urllib.request.urlopen(req, timeout=5) as resp:
        resp.read()

# 4. Spark oturumu
spark = (
    SparkSession.builder
    .appName("TrafficLightsAdaptiveStreaming")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# 5. Kafka'dan canlı telemetri akışını oku
raw_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_CFG["bootstrap_servers_docker"])
    .option("subscribe", KAFKA_CFG["topic_raw_events"])
    .option("startingOffsets", "latest")
    .load()
)

# 6. JSON ayrıştırma + Şerit normalizasyonu
parsed_df = (
    raw_stream
    .select(F.from_json(F.col("value").cast("string"), TELEMETRY_SCHEMA).alias("d"))
    .select("d.*")
    .withColumn("ts_ms", F.coalesce(F.col("event_timestamp"), F.col("event_timestamp_ms")))
    .withColumn("event_ts", (F.col("ts_ms") / 1000.0).cast("timestamp"))
    .withColumn("run_id_clean", F.coalesce(F.col("run_id"), F.lit("legacy")))
    .withColumn("run_mode_clean", F.coalesce(F.col("run_mode"), F.lit("dynamic")))
    .withColumn("scenario_clean", F.coalesce(F.col("scenario"), F.lit("senaryo_orta.rou.xml")))
    .withColumn("safe_lanes", F.greatest(F.col("lane_count"), F.lit(1)))
    .withColumn("vehicles_per_lane", F.col("vehicle_count") / F.col("safe_lanes"))
    .withColumn("halting_per_lane", F.col("halting_vehicles") / F.col("safe_lanes"))
)

# 7. Ham telemetriyi ClickHouse raw_telemetry tablosuna yazan kol
def write_raw_batch(batch_df, batch_id: int):
    batch_started_ms = int(time.time() * 1000)
    rows = batch_df.collect()
    if not rows:
        return
    raw_dicts = [
        {
            "run_id": r.run_id_clean,
            "corridor_id": r.corridor_id,
            "run_mode": r.run_mode_clean,
            "scenario": r.scenario_clean,
            "event_id": r.event_id,
            "tls_id": r.tls_id,
            "edge_id": r.edge_id,
            "road_role": r.road_role,
            "lane_count": int(r.safe_lanes),
            "current_program": r.current_program,
            "sim_time": float(r.sim_time),
            "event_timestamp": datetime.fromtimestamp(int(r.ts_ms) / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
            "vehicle_count": int(r.vehicle_count),
            "halting_vehicles": int(r.halting_vehicles),
            "queue_vehicles": int(r.queue_vehicles or r.halting_vehicles),
            "queue_length_m": float(r.queue_length_m or 0.0),
            "avg_speed_ms": float(r.avg_speed_ms),
            "avg_waiting_sec": float(r.avg_waiting_sec),
        }
        for r in rows
    ]
    insert_clickhouse("raw_telemetry", raw_dicts)
    elapsed_ms = max(int(time.time() * 1000) - batch_started_ms, 1)
    run_ids = sorted(set(r.run_id_clean for r in rows))
    source_times = sorted(set(int(r.ts_ms) for r in rows))
    max_source_gap_ms = max(
        (right - left for left, right in zip(source_times, source_times[1:])),
        default=0,
    )
    pipeline_row = [{
        "pipeline_name": "raw_telemetry",
        "batch_id": int(batch_id),
        "run_id": ",".join(run_ids),
        "processed_records": len(raw_dicts),
        "processing_time_ms": elapsed_ms,
        "records_per_second": round(len(raw_dicts) * 1000.0 / elapsed_ms, 3),
        "source_last_timestamp": datetime.fromtimestamp(int(max(r.ts_ms for r in rows)) / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
        "max_source_gap_ms": int(max_source_gap_ms),
        "continuity_ok": int(max_source_gap_ms <= 5000),
        "recorded_at": datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
    }]
    insert_clickhouse("pipeline_metrics", pipeline_row)

# 8. 15 saniyelik kayan pencere (5 saniye kaydırma)
win_dur = f"{THRESHOLDS['spark_window_sec']} seconds"
slide_dur = f"{THRESHOLDS['spark_slide_sec']} seconds"

windowed_df = (
    parsed_df
    .withWatermark("event_ts", "10 seconds")
    .groupBy(
        F.window(F.col("event_ts"), win_dur, slide_dur),
        F.col("corridor_id"),
        F.col("run_id_clean"),
        F.col("run_mode_clean").alias("run_mode"),
        F.col("scenario_clean").alias("scenario"),
        F.col("tls_id"),
        F.col("road_role"),
    )
    .agg(
        F.last("current_program").alias("current_program"),
        F.max("ts_ms").alias("source_ts_ms"),
        F.max("sim_time").alias("max_sim_time"),
        F.avg("vehicles_per_lane").alias("avg_vehicles_per_lane"),
        F.avg("halting_per_lane").alias("avg_halting_per_lane"),
        F.avg("queue_vehicles").alias("avg_queue_vehicles"),
        F.avg("queue_length_m").alias("avg_queue_length_m"),
        F.avg("avg_waiting_sec").alias("avg_waiting_sec"),
        F.avg("avg_speed_ms").alias("avg_speed_ms"),
    )
    .select(
        "corridor_id",
        "run_id_clean",
        "run_mode",
        "scenario",
        "tls_id",
        "road_role",
        "current_program",
        "source_ts_ms",
        "max_sim_time",
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        F.round("avg_vehicles_per_lane", 3).alias("avg_vehicles_per_lane"),
        F.round("avg_halting_per_lane", 3).alias("avg_halting_per_lane"),
        F.round("avg_queue_vehicles", 3).alias("avg_queue_vehicles"),
        F.round("avg_queue_length_m", 3).alias("avg_queue_length_m"),
        F.round("avg_waiting_sec", 3).alias("avg_waiting_sec"),
        F.round("avg_speed_ms", 3).alias("avg_speed_ms"),
    )
)

TLS_STATE = {}

producer = KafkaProducer(
    bootstrap_servers=KAFKA_CFG["bootstrap_servers_docker"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

def congestion_score(m) -> float:
    if not m:
        return 0.0
    v_ratio = float(m.avg_vehicles_per_lane) / max(THRESHOLDS["vehicles_per_lane_threshold"], 0.1)
    h_ratio = float(m.avg_halting_per_lane) / max(THRESHOLDS["halting_per_lane_threshold"], 0.1)
    w_ratio = float(m.avg_waiting_sec) / max(THRESHOLDS["avg_waiting_sec_threshold"], 0.1)
    return max(v_ratio, h_ratio, w_ratio)

def process_window_batch(batch_df, batch_id: int):
    batch_started_ms = int(time.time() * 1000)
    rows = batch_df.collect()
    if not rows:
        return

    # A) Pencere metriklerini ClickHouse windowed_metrics tablosuna yaz
    metric_dicts = [
        {
            "corridor_id": r.corridor_id,
            "run_mode": r.run_mode,
            "tls_id": r.tls_id,
            "road_role": r.road_role,
            "window_start": r.window_start.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
            "window_end": r.window_end.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
            "avg_vehicles_per_lane": float(r.avg_vehicles_per_lane),
            "avg_halting_per_lane": float(r.avg_halting_per_lane),
            "avg_queue_vehicles": float(r.avg_queue_vehicles),
            "avg_queue_length_m": float(r.avg_queue_length_m),
            "avg_waiting_sec": float(r.avg_waiting_sec),
            "avg_speed_ms": float(r.avg_speed_ms),
        }
        for r in rows
    ]
    insert_clickhouse("windowed_metrics", metric_dicts)

    # B) Dengeye Dönüşlü + Histerezisli Karar Motoru
    by_tls = {}
    for r in rows:
        if r.run_mode != "dynamic":
            continue
        by_tls.setdefault((r.corridor_id, r.tls_id, r.scenario, r.run_id_clean), {})[r.road_role] = r

    # Anti-ping-pong için alt sınırlar
    req_hits = int(THRESHOLDS["consecutive_windows_required"])
    hold_sim_sec = max(float(THRESHOLDS["min_plan_hold_sec"]), 90.0)
    max_priority_sec = max(float(THRESHOLDS.get("max_priority_sec", 1200.0)), 1200.0)

    ana_entry_threshold = float(THRESHOLDS.get("ana_cadde_entry_threshold", 2.50))
    yan_entry_threshold = float(THRESHOLDS.get("yan_yol_entry_threshold", 1.30))
    ana_relaxed_threshold = float(THRESHOLDS.get("ana_relaxed_threshold", 1.15))
    yan_to_ana_ratio = float(THRESHOLDS.get("yan_to_ana_ratio", 1.25))
    exit_threshold = float(THRESHOLDS.get("balanced_exit_threshold", 0.95))

    ana_tls_ids = set(THRESHOLDS.get("ana_cadde_tls_ids", []))
    yan_tls_ids = set(THRESHOLDS.get("yan_yol_tls_ids", ["TLS_1", "TLS_2", "TLS_3"]))
    priority_plans = THRESHOLDS.get("scenario_priority_plans", {})
    now_sec = time.time()
    cmd_sql_rows = []

    for (corridor_id, tls_id, scenario, run_id), roles in by_tls.items():
        ana = roles.get("ana_yol")
        yan = roles.get("yan_yol")

        ana_score = congestion_score(ana)
        yan_score = congestion_score(yan)

        ref_row = ana or yan
        current_prog = ref_row.current_program
        cur_sim_time = float(ref_row.max_sim_time or 0.0)
        source_ts_ms = int(ref_row.source_ts_ms or int(now_sec * 1000))

        state_key = (corridor_id, tls_id, scenario, run_id)
        state = TLS_STATE.setdefault(
            state_key,
            {
                "last_program": current_prog,
                "last_change_sim_time": -999.0,
                "last_sim_time": cur_sim_time,
                "candidate": None,
                "hits": 0,
            },
        )
        elapsed_in_plan = cur_sim_time - state["last_change_sim_time"]
        active_plan = state["last_program"]
        forced_rebalance = False

        # Anlık skor ve aday takibi (debug)
        print(
            f"[SKOR t={cur_sim_time:.0f}s] {tls_id} | plan={active_plan} | "
            f"ana={ana_score:.2f} | yan={yan_score:.2f} | "
            f"cand={state['candidate']} | hits={state['hits']}"
        )

        # Senaryo başına en iyi sabit planı doğrudan uygula (tanımlıysa)
        if priority_plans.get(scenario) in ("yan_yol", "ana_cadde"):
            target = priority_plans[scenario]
            reason = f"senaryo_oncelikli_sabit_plan(ana={ana_score:.2f},yan={yan_score:.2f})"

        # 1) Maksimum öncelik süresi dolduysa ve karşı yön gerçekten yoğunlaştıysa dengeye dön
        elif active_plan == "ana_cadde" and elapsed_in_plan >= max_priority_sec and yan_score >= ana_score * 0.75:
            target = "dengeli"
            reason = f"max_oncelik_suresi_doldu_dengeye_donus(ana={ana_score:.2f},yan={yan_score:.2f})"
            forced_rebalance = True
        elif active_plan == "yan_yol" and elapsed_in_plan >= max_priority_sec and ana_score >= yan_score * 0.75:
            target = "dengeli"
            reason = f"max_oncelik_suresi_doldu_dengeye_donus(ana={ana_score:.2f},yan={yan_score:.2f})"
            forced_rebalance = True

        # 2) Ana cadde belirgin biçimde yoğunsa ana_cadde planına geç (sadece izinli kavşaklarda)
        elif (
            tls_id in ana_tls_ids
            and ana_score >= ana_entry_threshold
            and ana_score >= yan_score * 0.90
        ):
            target = "ana_cadde"
            reason = f"ana_cadde_oncelikli(ana={ana_score:.2f},yan={yan_score:.2f})"

        # 3) Ana cadde rahatken yan yol kritikse yan_yol planına geç
        elif (
            tls_id in yan_tls_ids
            and yan_score >= yan_entry_threshold
            and ana_score < ana_relaxed_threshold
            and yan_score >= ana_score * yan_to_ana_ratio
        ):
            target = "yan_yol"
            reason = f"yan_yol_kritik_ana_rahat(ana={ana_score:.2f},yan={yan_score:.2f})"

        # 4) Çıkış eşiği: her iki yön de rahatlayınca dengeye dön
        elif ana_score < exit_threshold and yan_score < exit_threshold:
            target = "dengeli"
            reason = f"trafik_dengeli_normale_donus(ana={ana_score:.2f},yan={yan_score:.2f})"

        # 5) Histerezis ara bölgesi: mevcut planı koru (ping-pong engelleyici)
        else:
            target = active_plan
            reason = f"histerezis_mevcut_plan_korundu(ana={ana_score:.2f},yan={yan_score:.2f})"

        print(
            f"[HEDEF t={cur_sim_time:.0f}s] {tls_id} | "
            f"target={target} active={active_plan} req_hits={req_hits} "
            f"hits_before={state['hits']} elapsed={elapsed_in_plan:.0f}s "
            f"hold={hold_sim_sec:.0f}s",
            flush=True,
        )

        if target == active_plan:
            state["candidate"] = None
            state["hits"] = 0
            continue

        if forced_rebalance:
            state["hits"] = req_hits
        else:
            if state["candidate"] == target:
                state["hits"] += 1
            else:
                state["candidate"] = target
                state["hits"] = 1

        if state["hits"] < req_hits or elapsed_in_plan < hold_sim_sec:
            continue

        cmd_ts_ms = int(now_sec * 1000)
        latency_ms = max(cmd_ts_ms - source_ts_ms, 0)
        cmd_id = f"cmd_{tls_id}_{int(cur_sim_time)}_{uuid.uuid4().hex[:4]}"

        kafka_cmd = {
            "event_type": "SIGNAL_PLAN_CHANGE",
            "corridor_id": corridor_id,
            "run_id": run_id,
            "command_id": cmd_id,
            "tls_id": tls_id,
            "target_program": target,
            "reason": reason,
            "source_event_timestamp_ms": source_ts_ms,
            "command_timestamp_ms": cmd_ts_ms,
        }
        producer.send(KAFKA_CFG["topic_signal_commands"], value=kafka_cmd)

        cmd_sql_rows.append({
            "corridor_id": corridor_id,
            "command_id": cmd_id,
            "tls_id": tls_id,
            "previous_program": active_plan,
            "target_program": target,
            "reason": reason,
            "source_event_timestamp": datetime.fromtimestamp(source_ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
            "command_timestamp": datetime.fromtimestamp(cmd_ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
            "decision_latency_ms": latency_ms,
        })

        print(f"[KARAR t={cur_sim_time:.0f}s] {tls_id}: {active_plan} -> {target} ({reason})")
        state["last_program"] = target
        state["last_change_sim_time"] = cur_sim_time
        state["candidate"] = None
        state["hits"] = 0

    producer.flush()
    insert_clickhouse("signal_commands", cmd_sql_rows)
    elapsed_ms = max(int(time.time() * 1000) - batch_started_ms, 1)
    run_ids = sorted(set(r.run_id_clean for r in rows))
    source_times = sorted(set(int(r.source_ts_ms) for r in rows))
    max_source_gap_ms = max(
        (right - left for left, right in zip(source_times, source_times[1:])),
        default=0,
    )
    pipeline_row = [{
        "pipeline_name": "decision_window",
        "batch_id": int(batch_id),
        "run_id": ",".join(run_ids),
        "processed_records": len(rows),
        "processing_time_ms": elapsed_ms,
        "records_per_second": round(len(rows) * 1000.0 / elapsed_ms, 3),
        "source_last_timestamp": datetime.fromtimestamp(int(max(r.source_ts_ms for r in rows)) / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
        "max_source_gap_ms": int(max_source_gap_ms),
        "continuity_ok": int(max_source_gap_ms <= 5000),
        "recorded_at": datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
    }]
    insert_clickhouse("pipeline_metrics", pipeline_row)

# 9. İki akışı paralel başlat (5 saniye trigger ile batch gecikmesini önle)
raw_query = (
    parsed_df.writeStream
    .outputMode("append")
    .foreachBatch(write_raw_batch)
    .trigger(processingTime="5 seconds")
    .option("checkpointLocation", "/tmp/spark_raw_checkpoint_v3")
    .start()
)

decision_query = (
    windowed_df.writeStream
    .outputMode("update")
    .foreachBatch(process_window_batch)
    .trigger(processingTime="5 seconds")
    .option("checkpointLocation", "/tmp/spark_decision_checkpoint_v3")
    .start()
)

print("PySpark Ham Kayıt + Karar Motoru başlatıldı -> traffic-raw-events dinleniyor...")
spark.streams.awaitAnyTermination()
