-- ŞABLON: 00_init.sh, __X__ yer tutucularını .env değerleriyle doldurup çalıştırır.
-- ClickHouse şeması: Kafka engine tabloları topic'leri doğrudan tüketir,
-- materialized view'lar MergeTree tablolarına (zaman serisi deposu) yazar.

CREATE DATABASE IF NOT EXISTS traffic;

-- ------------------------------------------------------------------
-- 1) Ham şerit ölçümleri  (traffic.raw)
-- ------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS traffic.raw_lane
(
    ts             DateTime64(3),
    run_id         LowCardinality(String),
    scenario       LowCardinality(String),
    mode           LowCardinality(String),
    tls_id         LowCardinality(String),
    lane_id        LowCardinality(String),
    phase_group    UInt8,
    plan           LowCardinality(String),
    phase_index    UInt16,
    sim_time       Float64,
    event_ts_ms    UInt64,
    produced_ts_ms UInt64,
    vehicle_count  UInt16,
    halting        UInt16,
    mean_speed     Float32,
    occupancy      Float32,
    waiting_time   Float32,
    lane_length    Float32,
    n_groups       UInt8
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(ts)
ORDER BY (run_id, tls_id, lane_id, ts)
TTL toDateTime(ts) + INTERVAL 30 DAY;

CREATE TABLE IF NOT EXISTS traffic.raw_lane_queue
(
    run_id String, scenario String, mode String, tls_id String, lane_id String,
    phase_group UInt8, plan String, phase_index UInt16, sim_time Float64,
    event_ts_ms UInt64, produced_ts_ms UInt64, vehicle_count UInt16, halting UInt16,
    mean_speed Float32, occupancy Float32, waiting_time Float32, lane_length Float32, n_groups UInt8
)
ENGINE = Kafka
SETTINGS kafka_broker_list = '__KAFKA_BOOTSTRAP__',
         kafka_topic_list = '__TOPIC_RAW__',
         kafka_group_name = 'clickhouse-raw',
         kafka_format = 'JSONEachRow',
         kafka_num_consumers = 1,
         kafka_skip_broken_messages = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS traffic.raw_lane_mv TO traffic.raw_lane AS
SELECT fromUnixTimestamp64Milli(toInt64(produced_ts_ms)) AS ts, *
FROM traffic.raw_lane_queue;

-- ------------------------------------------------------------------
-- 2) Spark pencere göstergeleri  (traffic.metrics)
-- ------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS traffic.tls_metrics
(
    ts                 DateTime64(3),
    run_id             LowCardinality(String),
    scenario           LowCardinality(String),
    mode               LowCardinality(String),
    tls_id             LowCardinality(String),
    phase_group        UInt8,
    n_groups           UInt8,
    plan               LowCardinality(String),
    records            UInt32,
    lanes              UInt16,
    window_start_ms    UInt64,
    window_end_ms      UInt64,
    window_end_sim     Float64,
    queue              Float32,
    max_lane_queue     UInt16,
    vehicles           Float32,
    avg_wait_s         Float32,
    avg_speed          Float32,
    occupancy          Float32,
    max_produced_ts_ms UInt64,
    spark_emit_ts_ms   UInt64
)
ENGINE = MergeTree
ORDER BY (run_id, tls_id, window_end_ms, phase_group);

CREATE TABLE IF NOT EXISTS traffic.tls_metrics_queue
(
    run_id String, scenario String, mode String, tls_id String, phase_group UInt8, n_groups UInt8,
    plan String, records UInt32, lanes UInt16, window_start_ms UInt64, window_end_ms UInt64,
    window_end_sim Float64, queue Float32, max_lane_queue UInt16, vehicles Float32,
    avg_wait_s Float32, avg_speed Float32, occupancy Float32,
    max_produced_ts_ms UInt64, spark_emit_ts_ms UInt64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = '__KAFKA_BOOTSTRAP__',
         kafka_topic_list = '__TOPIC_METRICS__',
         kafka_group_name = 'clickhouse-metrics',
         kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS traffic.tls_metrics_mv TO traffic.tls_metrics AS
SELECT fromUnixTimestamp64Milli(toInt64(spark_emit_ts_ms)) AS ts, *
FROM traffic.tls_metrics_queue;

-- ------------------------------------------------------------------
-- 3) Karar servisi pencere değerlendirmeleri  (traffic.tls_state)
-- ------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS traffic.tls_state
(
    ts                  DateTime64(3),
    run_id              LowCardinality(String),
    scenario            LowCardinality(String),
    mode                LowCardinality(String),
    tls_id              LowCardinality(String),
    window_end_ms       UInt64,
    window_end_sim      Float64,
    level               LowCardinality(String),
    active_plan         LowCardinality(String),
    desired_plan        LowCardinality(String),
    action              LowCardinality(String),
    queue               Float32,
    queue_per_lane      Float32,
    vehicles            Float32,
    avg_wait_s          Float32,
    avg_speed           Float32,
    occupancy           Float32,
    lanes               UInt16,
    groups              UInt8,
    max_produced_ts_ms  UInt64,
    spark_emit_ts_ms    UInt64,
    decision_ts_ms      UInt64,
    pipeline_latency_ms Int64
)
ENGINE = MergeTree
ORDER BY (run_id, tls_id, window_end_ms);

CREATE TABLE IF NOT EXISTS traffic.tls_state_queue
(
    run_id String, scenario String, mode String, tls_id String, window_end_ms UInt64,
    window_end_sim Float64, level String, active_plan String, desired_plan String, action String,
    queue Float32, queue_per_lane Float32, vehicles Float32, avg_wait_s Float32, avg_speed Float32,
    occupancy Float32, lanes UInt16, groups UInt8, max_produced_ts_ms UInt64,
    spark_emit_ts_ms UInt64, decision_ts_ms UInt64, pipeline_latency_ms Int64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = '__KAFKA_BOOTSTRAP__',
         kafka_topic_list = '__TOPIC_TLS_STATE__',
         kafka_group_name = 'clickhouse-tls-state',
         kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS traffic.tls_state_mv TO traffic.tls_state AS
SELECT fromUnixTimestamp64Milli(toInt64(decision_ts_ms)) AS ts, *
FROM traffic.tls_state_queue;

-- ------------------------------------------------------------------
-- 4) Uygulanan kontrol değişiklikleri + uçtan uca gecikme  (traffic.events)
-- ------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS traffic.control_events
(
    ts               DateTime64(3),
    run_id           LowCardinality(String),
    scenario         LowCardinality(String),
    mode             LowCardinality(String),
    tls_id           LowCardinality(String),
    old_plan         LowCardinality(String),
    new_plan         LowCardinality(String),
    reason           String,
    level            LowCardinality(String),
    window_end_sim   Float64,
    sim_time         Float64,
    produced_ts_ms   UInt64,
    spark_emit_ts_ms UInt64,
    decision_ts_ms   UInt64,
    applied_ts_ms    UInt64,
    e2e_latency_ms   Int64
)
ENGINE = MergeTree
ORDER BY (run_id, tls_id, applied_ts_ms);

CREATE TABLE IF NOT EXISTS traffic.control_events_queue
(
    run_id String, scenario String, mode String, tls_id String, old_plan String, new_plan String,
    reason String, level String, window_end_sim Float64, sim_time Float64, produced_ts_ms UInt64,
    spark_emit_ts_ms UInt64, decision_ts_ms UInt64, applied_ts_ms UInt64, e2e_latency_ms Int64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = '__KAFKA_BOOTSTRAP__',
         kafka_topic_list = '__TOPIC_EVENTS__',
         kafka_group_name = 'clickhouse-events',
         kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS traffic.control_events_mv TO traffic.control_events AS
SELECT fromUnixTimestamp64Milli(toInt64(applied_ts_ms)) AS ts, *
FROM traffic.control_events_queue;

-- ------------------------------------------------------------------
-- 5) Spark mikro-batch istatistikleri (işlenen kayıt/saniye)
-- ------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS traffic.pipeline_stats
(
    ts_ms                     UInt64,
    ts                        DateTime64(3) MATERIALIZED fromUnixTimestamp64Milli(toInt64(ts_ms)),
    batch_id                  Int64,
    num_input_rows            UInt64,
    input_rows_per_second     Float64,
    processed_rows_per_second Float64,
    batch_duration_ms         UInt64
)
ENGINE = MergeTree
ORDER BY ts_ms;

-- ------------------------------------------------------------------
-- 6) Koşu özetleri (deney koşucusu yazar)
-- ------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS traffic.run_summary
(
    run_id             String,
    scenario           LowCardinality(String),
    seed               UInt32,
    mode               LowCardinality(String),
    duration_s         Float64,
    vehicles_arrived   UInt32,
    throughput_veh_h   Float64,
    avg_travel_time_s  Float64,
    avg_waiting_time_s Float64,
    avg_time_loss_s    Float64,
    avg_stops          Float64,
    avg_speed_ms       Float64,
    avg_queue_veh      Float64,
    max_queue_veh      UInt32,
    teleports          UInt32,
    plan_switches      UInt32,
    records_sent       UInt64,
    wall_time_s        Float64,
    records_per_s      Float64,
    inserted_at        DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(inserted_at)
ORDER BY (scenario, mode, seed, run_id);
