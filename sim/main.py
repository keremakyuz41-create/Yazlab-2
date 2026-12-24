"""Simülasyon servisinin giriş noktası.

Kullanım (konteyner içinde):
  python main.py network [--force]        # OSM -> SUMO ağı + kavşak seçimi
  python main.py demo                      # DEMO_SCENARIO'yu adaptif modda bir kez koşar
  python main.py run --scenario surge --seed 11 --mode adaptive
  python main.py experiments               # tüm deney matrisi + analiz
  python main.py analyze                   # yalnızca analiz (results/runs.csv)
"""
import argparse
import csv
import json
import os
import sys
import time

from common.clickhouse_http import ClickHouseHTTP
from common.config_loader import load_config
from build_network import ensure_network
from routes import generate_routes
from simulation import KafkaBus, run_once

SUMMARY_FIELDS = [
    "run_id", "scenario", "seed", "mode", "duration_s", "vehicles_arrived", "throughput_veh_h",
    "avg_travel_time_s", "avg_waiting_time_s", "avg_time_loss_s", "avg_stops", "avg_speed_ms",
    "avg_queue_veh", "max_queue_veh", "teleports", "plan_switches", "records_sent", "wall_time_s",
    "records_per_s",
]
# yalnızca runs.csv ve summary.json içinde (ClickHouse şemasında yok)
CSV_FIELDS = SUMMARY_FIELDS + ["vehicles_unfinished", "vehicles_undeparted"]


def wait_for_pipeline(ch, timeout=240):
    """Spark sorgusu başlayana kadar bekler (aksi halde ilk pencereler kaçar)."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            rows = ch.query("SELECT count() AS c FROM pipeline_stats WHERE batch_id = -1")
            if rows and int(rows[0]["c"]) > 0:
                print("[main] Spark akışı hazır.", flush=True)
                return
        except Exception as exc:  # ClickHouse henüz hazır olmayabilir
            print(f"[main] pipeline bekleniyor: {exc}", flush=True)
        time.sleep(5)
    print("[main] UYARI: Spark hazır sinyali alınamadı, yine de devam ediliyor.", flush=True)


def save_summary(cfg, ch, summary, csv_name):
    path = os.path.join(cfg["simulation"]["results_dir"], csv_name)
    new = not os.path.exists(path)
    with open(path, "a", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=CSV_FIELDS, extrasaction="ignore")
        if new:
            w.writeheader()
        w.writerow(summary)
    try:
        ch.insert("run_summary", [{k: summary[k] for k in SUMMARY_FIELDS}])
    except Exception as exc:
        print(f"[main] run_summary ClickHouse'a yazılamadı: {exc}", flush=True)


def do_run(cfg, ch, bus, scenario, seed, mode, csv_name="runs.csv"):
    net_file, sel_file = ensure_network(cfg)
    with open(sel_file, encoding="utf-8") as fh:
        selected = json.load(fh)["tls"]
    rou = generate_routes(cfg, scenario, seed, net_file, selected)
    summary = run_once(cfg, scenario, seed, mode, net_file, rou, selected, bus)
    save_summary(cfg, ch, summary, csv_name)
    return summary


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("command", choices=["network", "demo", "run", "experiments", "analyze"])
    ap.add_argument("--scenario", default=os.environ.get("DEMO_SCENARIO", "surge"))
    ap.add_argument("--seed", type=int, default=int(os.environ.get("DEMO_SEED", "11")))
    ap.add_argument("--mode", default=os.environ.get("DEMO_MODE", "adaptive"), choices=["fixed", "adaptive"])
    ap.add_argument("--force", action="store_true")
    args = ap.parse_args()

    cfg = load_config()
    os.makedirs(cfg["simulation"]["results_dir"], exist_ok=True)

    if args.command == "network":
        ensure_network(cfg, force=args.force)
        return
    if args.command == "analyze":
        from analyze import analyze
        analyze(cfg)
        return

    ch = ClickHouseHTTP.from_config(cfg)
    ensure_network(cfg)
    wait_for_pipeline(ch)
    bus = KafkaBus(cfg)

    if args.command in ("demo", "run"):
        # demo koşusu deney tablosuna (runs.csv) karışmasın
        csv_name = "demo_runs.csv" if args.command == "demo" else "runs.csv"
        do_run(cfg, ch, bus, args.scenario, args.seed, args.mode, csv_name)
        return

    ex = cfg["experiments"]
    total = len(ex["scenarios"]) * len(ex["seeds"]) * len(ex["modes"])
    i = 0
    for scenario in ex["scenarios"]:
        for seed in ex["seeds"]:
            for mode in ex["modes"]:
                i += 1
                print(f"\n===== Deney {i}/{total}: {scenario} seed={seed} mode={mode} =====", flush=True)
                do_run(cfg, ch, bus, scenario, seed, mode)
                time.sleep(float(ex["cooldown_s"]))
    from analyze import analyze
    analyze(cfg)


if __name__ == "__main__":
    sys.exit(main())
