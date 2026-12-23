CREATE DATABASE IF NOT EXISTS traffic_db;

CREATE TABLE IF NOT EXISTS traffic_db.raw_telemetry (
    run_id String DEFAULT '',
    corridor_id LowCardinality(String),
    run_mode LowCardinality(String),
    scenario LowCardinality(String),
    event_id String,
    tls_id LowCardinality(String),
    edge_id LowCardinality(String),
    road_role LowCardinality(String),
    lane_count UInt8,
    current_program LowCardinality(String),
    sim_time Float32,
    event_timestamp DateTime64(3),
    vehicle_count UInt16,
    halting_vehicles UInt16,
    queue_vehicles UInt16 DEFAULT 0,
    queue_length_m Float32 DEFAULT 0,
    avg_speed_ms Float32,
    avg_waiting_sec Float32
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(event_timestamp)
ORDER BY (corridor_id, run_mode, tls_id, event_timestamp);

CREATE TABLE IF NOT EXISTS traffic_db.windowed_metrics (
    corridor_id LowCardinality(String),
    run_mode LowCardinality(String),
    tls_id LowCardinality(String),
    road_role LowCardinality(String),
    window_start DateTime64(3),
    window_end DateTime64(3),
    avg_vehicles_per_lane Float32,
    avg_halting_per_lane Float32,
    avg_queue_vehicles Float32,
    avg_queue_length_m Float32,
    avg_waiting_sec Float32,
    avg_speed_ms Float32
) ENGINE = MergeTree()
ORDER BY (corridor_id, run_mode, tls_id, window_end);

CREATE TABLE IF NOT EXISTS traffic_db.signal_commands (
    corridor_id LowCardinality(String),
    command_id String,
    tls_id LowCardinality(String),
    previous_program LowCardinality(String),
    target_program LowCardinality(String),
    reason String,
    source_event_timestamp DateTime64(3),
    command_timestamp DateTime64(3),
    decision_latency_ms Int64,
    applied_timestamp DateTime64(3) DEFAULT toDateTime64('1970-01-01 00:00:00', 3),
    end_to_end_latency_ms Int64 DEFAULT 0
) ENGINE = MergeTree()
ORDER BY (corridor_id, tls_id, command_timestamp);

CREATE TABLE IF NOT EXISTS traffic_db.simulation_runs (
    run_id String,
    corridor_id String,
    scenario String,
    run_mode String,
    seed Int32,
    duration_sec Float64,
    total_events UInt32,
    applied_commands UInt32,
    avg_waiting_sec Float64,
    weighted_waiting_sec Float64 DEFAULT 0,
    warmup_sec UInt32 DEFAULT 0,
    active_plan String DEFAULT '',
    teleport_count UInt32,
    avg_travel_time_sec Float64 DEFAULT 0,
    completed_vehicles UInt32 DEFAULT 0,
    avg_queue_vehicles Float64 DEFAULT 0,
    avg_queue_length_m Float64 DEFAULT 0,
    throughput_vph Float64 DEFAULT 0,
    avg_stop_count Float64 DEFAULT 0,
    total_stop_count UInt32 DEFAULT 0,
    avg_pipeline_latency_ms Float64 DEFAULT 0,
    created_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (scenario, run_mode, created_at);

ALTER TABLE traffic_db.simulation_runs
    ADD COLUMN IF NOT EXISTS weighted_waiting_sec Float64 DEFAULT 0;
ALTER TABLE traffic_db.simulation_runs
    ADD COLUMN IF NOT EXISTS warmup_sec UInt32 DEFAULT 0;
ALTER TABLE traffic_db.simulation_runs
    ADD COLUMN IF NOT EXISTS active_plan String DEFAULT '';

ALTER TABLE traffic_db.raw_telemetry
    ADD COLUMN IF NOT EXISTS run_id String DEFAULT '';

ALTER TABLE traffic_db.simulation_runs
    ADD COLUMN IF NOT EXISTS avg_travel_time_sec Float64 DEFAULT 0;
ALTER TABLE traffic_db.simulation_runs
    ADD COLUMN IF NOT EXISTS completed_vehicles UInt32 DEFAULT 0;
ALTER TABLE traffic_db.simulation_runs
    ADD COLUMN IF NOT EXISTS avg_queue_vehicles Float64 DEFAULT 0;
ALTER TABLE traffic_db.simulation_runs
    ADD COLUMN IF NOT EXISTS avg_queue_length_m Float64 DEFAULT 0;

ALTER TABLE traffic_db.raw_telemetry
    ADD COLUMN IF NOT EXISTS queue_vehicles UInt16 DEFAULT 0;
ALTER TABLE traffic_db.raw_telemetry
    ADD COLUMN IF NOT EXISTS queue_length_m Float32 DEFAULT 0;

ALTER TABLE traffic_db.windowed_metrics
    ADD COLUMN IF NOT EXISTS avg_queue_vehicles Float32 DEFAULT 0;
ALTER TABLE traffic_db.windowed_metrics
    ADD COLUMN IF NOT EXISTS avg_queue_length_m Float32 DEFAULT 0;

ALTER TABLE traffic_db.signal_commands
    ADD COLUMN IF NOT EXISTS applied_timestamp DateTime64(3) DEFAULT toDateTime64('1970-01-01 00:00:00', 3);
ALTER TABLE traffic_db.signal_commands
    ADD COLUMN IF NOT EXISTS end_to_end_latency_ms Int64 DEFAULT 0;

ALTER TABLE traffic_db.simulation_runs
    ADD COLUMN IF NOT EXISTS throughput_vph Float64 DEFAULT 0;
ALTER TABLE traffic_db.simulation_runs
    ADD COLUMN IF NOT EXISTS avg_stop_count Float64 DEFAULT 0;
ALTER TABLE traffic_db.simulation_runs
    ADD COLUMN IF NOT EXISTS total_stop_count UInt32 DEFAULT 0;
ALTER TABLE traffic_db.simulation_runs
    ADD COLUMN IF NOT EXISTS avg_pipeline_latency_ms Float64 DEFAULT 0;

CREATE TABLE IF NOT EXISTS traffic_db.pipeline_metrics (
    pipeline_name LowCardinality(String),
    batch_id Int64,
    run_id String,
    processed_records UInt32,
    processing_time_ms Int64,
    records_per_second Float64,
    source_last_timestamp DateTime64(3),
    max_source_gap_ms Int64 DEFAULT 0,
    continuity_ok UInt8 DEFAULT 1,
    recorded_at DateTime64(3)
) ENGINE = MergeTree()
ORDER BY (pipeline_name, recorded_at);

ALTER TABLE traffic_db.pipeline_metrics
    ADD COLUMN IF NOT EXISTS max_source_gap_ms Int64 DEFAULT 0;
ALTER TABLE traffic_db.pipeline_metrics
    ADD COLUMN IF NOT EXISTS continuity_ok UInt8 DEFAULT 1;

CREATE TABLE IF NOT EXISTS traffic_db.command_applications (
    command_id String,
    run_id String,
    corridor_id LowCardinality(String),
    tls_id LowCardinality(String),
    target_program LowCardinality(String),
    source_event_timestamp_ms Int64,
    applied_timestamp_ms Int64,
    end_to_end_latency_ms Int64
) ENGINE = MergeTree()
ORDER BY (corridor_id, tls_id, applied_timestamp_ms);
