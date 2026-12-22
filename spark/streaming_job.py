"""Spark Structured Streaming: kavşak düzeyinde pencere tabanlı trafik göstergeleri.

traffic.raw (şerit ölçümleri) -> [olay zamanı penceresi + watermark]
  -> (run_id, tls_id, phase_group) başına:
       queue        : pencere içindeki ortalama duran araç sayısı (kuyruk)
       avg_wait_s   : araç başına birikmiş ortalama bekleme süresi
       avg_speed    : araç ağırlıklı ortalama hız (m/s)
       occupancy    : ortalama doluluk (%)
  -> traffic.metrics

NOT: Spark yalnızca ANALİZ yapar; kontrol kararı ayrı karar servisinde verilir.
"""
import base64
import json
import os
import threading
import time
import urllib.parse
import urllib.request
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, LongType, StringType,
                               StructField, StructType)

sys.path.insert(0, "/app")
from common.config_loader import load_config  # noqa: E402

RAW_SCHEMA = StructType([
    StructField("run_id", StringType()),
    StructField("scenario", StringType()),
    StructField("mode", StringType()),
    StructField("tls_id", StringType()),
    StructField("lane_id", StringType()),
    StructField("phase_group", IntegerType()),
    StructField("n_groups", IntegerType()),
    StructField("plan", StringType()),
    StructField("phase_index", IntegerType()),
    StructField("sim_time", DoubleType()),
    StructField("event_ts_ms", LongType()),
    StructField("produced_ts_ms", LongType()),
    StructField("vehicle_count", IntegerType()),
    StructField("halting", IntegerType()),
    StructField("mean_speed", DoubleType()),
    StructField("occupancy", DoubleType()),
    StructField("waiting_time", DoubleType()),
    StructField("lane_length", DoubleType()),
])


class ClickHouseWriter:
    def __init__(self, c):
        self.url = f"http://{c['host']}:{c['http_port']}/?database={c['database']}&query=" + \
            urllib.parse.quote("INSERT INTO pipeline_stats FORMAT JSONEachRow")
        tok = base64.b64encode(f"{c['user']}:{c['password']}".encode()).decode()
        self.headers = {"Authorization": f"Basic {tok}"}

    def insert(self, row):
        req = urllib.request.Request(self.url, data=json.dumps(row).encode(), headers=self.headers, method="POST")
        urllib.request.urlopen(req, timeout=10).read()




def progress_reporter(query, writer, interval, stop):
    last = None
    while not stop.is_set():
        p = query.lastProgress
        if p and p.get("batchId") != last:
            last = p.get("batchId")
            try:
                writer.insert({
                    "ts_ms": int(time.time() * 1000),
                    "batch_id": int(p.get("batchId", 0)),
                    "num_input_rows": int(p.get("numInputRows", 0)),
                    "input_rows_per_second": float(p.get("inputRowsPerSecond") or 0.0),
                    "processed_rows_per_second": float(p.get("processedRowsPerSecond") or 0.0),
                    "batch_duration_ms": int((p.get("durationMs") or {}).get("triggerExecution", 0)),
                })
            except Exception as exc:
                print(f"[spark] pipeline_stats yazılamadı: {exc}", flush=True)
        stop.wait(interval)


def main():
    cfg = load_config()
    k, s = cfg["kafka"], cfg["spark"]
    sim = cfg["simulation"]

    spark = (SparkSession.builder.appName("traffic-window-analytics")
             .config("spark.sql.shuffle.partitions", str(s["shuffle_partitions"]))
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", k["bootstrap_servers"])
           .option("subscribe", k["topics"]["raw"])
           .option("startingOffsets", "latest")
           .option("failOnDataLoss", "false")
           .load())

    rec = (raw.select(F.from_json(F.col("value").cast("string"), RAW_SCHEMA).alias("r"))
           .select("r.*")
           .where(F.col("tls_id").isNotNull())
           .withColumn("event_time", (F.col("event_ts_ms") / 1000.0).cast("timestamp")))

    interval = float(sim["publish_interval_s"])
    agg = (rec.withWatermark("event_time", s["watermark"])
           .groupBy(F.window("event_time", s["window"]), "run_id", "scenario", "mode", "tls_id", "phase_group")
           .agg(F.count(F.lit(1)).alias("records"),
                F.min("sim_time").alias("sim_start"),
                F.max("sim_time").alias("sim_end"),
                F.max("n_groups").alias("n_groups"),
                F.sum("halting").alias("sum_halting"),
                F.max("halting").alias("max_lane_queue"),
                F.sum("vehicle_count").alias("sum_veh"),
                F.sum("waiting_time").alias("sum_wait"),
                F.sum(F.col("mean_speed") * F.col("vehicle_count")).alias("sum_speed_w"),
                F.avg("mean_speed").alias("avg_lane_speed"),
                F.avg("occupancy").alias("occupancy"),
                F.max_by("plan", "sim_time").alias("plan"),
                F.max("produced_ts_ms").alias("max_produced_ts_ms")))

    n_samples = F.greatest((F.col("sim_end") - F.col("sim_start")) / F.lit(interval) + 1, F.lit(1.0))
    out = (agg.select(
        "run_id", "scenario", "mode", "tls_id", "phase_group", "n_groups", "plan", "records",
        (F.unix_millis(F.col("window.start"))).alias("window_start_ms"),
        (F.unix_millis(F.col("window.end"))).alias("window_end_ms"),
        F.col("sim_end").alias("window_end_sim"),
        F.round(F.col("records") / n_samples).cast("int").alias("lanes"),
        (F.col("sum_halting") / n_samples).alias("queue"),
        F.col("max_lane_queue"),
        (F.col("sum_veh") / n_samples).alias("vehicles"),
        (F.col("sum_wait") / F.greatest(F.col("sum_veh"), F.lit(1))).alias("avg_wait_s"),
        F.when(F.col("sum_veh") > 0, F.col("sum_speed_w") / F.col("sum_veh"))
         .otherwise(F.col("avg_lane_speed")).alias("avg_speed"),
        F.col("occupancy"),
        "max_produced_ts_ms",
        F.unix_millis(F.current_timestamp()).alias("spark_emit_ts_ms"),
    ))

    kafka_out = out.select(
        F.concat_ws("|", "run_id", "tls_id").alias("key"),
        F.to_json(F.struct(*[F.col(c) for c in out.columns])).alias("value"))

    query = (kafka_out.writeStream.format("kafka")
             .option("kafka.bootstrap.servers", k["bootstrap_servers"])
             .option("topic", k["topics"]["metrics"])
             .option("checkpointLocation", "/tmp/checkpoints/metrics")
             .outputMode("append")
             .trigger(processingTime=s["trigger"])
             .queryName("tls_window_metrics")
             .start())

    writer = ClickHouseWriter(cfg["clickhouse"])
    for _ in range(30):  # hazır sinyali (sim servisi bunu bekler)
        try:
            writer.insert({"ts_ms": int(time.time() * 1000), "batch_id": -1, "num_input_rows": 0,
                           "input_rows_per_second": 0.0, "processed_rows_per_second": 0.0,
                           "batch_duration_ms": 0})
            break
        except Exception as exc:
            print(f"[spark] ClickHouse bekleniyor: {exc}", flush=True)
            time.sleep(3)
    print("[spark] akış sorgusu başladı.", flush=True)

    stop = threading.Event()
    th = threading.Thread(target=progress_reporter, args=(query, writer, float(s["progress_interval_s"]), stop),
                          daemon=True)
    th.start()
    try:
        query.awaitTermination()
    finally:
        stop.set()


if __name__ == "__main__":
    os.environ.setdefault("PYSPARK_PYTHON", "python3")
    main()
