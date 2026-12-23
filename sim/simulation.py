"""SUMO + TraCI simülasyon koşucusu ve Kafka üreticisi.

Her koşu:
  * SUMO'yu verilen rota dosyası ve tohum ile başlatır,
  * seçili kavşakların giriş şeritlerinden her publish_interval'de ölçüm
    alır ve `traffic.raw` topic'ine JSON olarak gönderir,
  * adaptive modda `traffic.control` topic'ini dinler, gelen plan
    komutlarını TraCI ile uygular ve uygulanma olayını uçtan uca gecikme
    bilgisiyle `traffic.events` topic'ine yazar,
  * koşu sonunda tripinfo çıktısından trafik metriklerini hesaplar.
"""
import json
import os
import time
import uuid
import xml.etree.ElementTree as ET
from datetime import datetime

import traci
from confluent_kafka import Consumer, Producer

from signal_plans import TLSPlans
from sumo_env import binary


def now_ms() -> int:
    return int(time.time() * 1000)


class KafkaBus:
    def __init__(self, cfg):
        k = cfg["kafka"]
        self.topics = k["topics"]
        self.bootstrap = k["bootstrap_servers"]
        self.producer = Producer({
            "bootstrap.servers": self.bootstrap,
            "linger.ms": 5,
            "queue.buffering.max.messages": 500000,
            "client.id": "sumo-producer",
        })
        self.consumer = None

    def send(self, topic_key, record, key=None):
        payload = json.dumps(record, separators=(",", ":")).encode("utf-8")
        while True:
            try:
                self.producer.produce(self.topics[topic_key], payload, key=key)
                break
            except BufferError:
                self.producer.poll(0.05)
        self.producer.poll(0)

    def open_control_consumer(self):
        self.consumer = Consumer({
            "bootstrap.servers": self.bootstrap,
            "group.id": f"sumo-control-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "latest",
            "enable.auto.commit": True,
        })
        self.consumer.subscribe([self.topics["control"]])
        deadline = time.time() + 20
        while not self.consumer.assignment() and time.time() < deadline:
            self.consumer.poll(0.5)

    def poll_control(self):
        if self.consumer is None:
            return []
        out = []
        for msg in self.consumer.consume(num_messages=200, timeout=0):
            if msg.error():
                continue
            try:
                out.append(json.loads(msg.value()))
            except ValueError:
                pass
        return out

    def close(self):
        self.producer.flush(10)
        if self.consumer is not None:
            self.consumer.close()
            self.consumer = None


class EventClock:
    """Spark watermark'ı için koşular arasında monoton artan olay zamanı tabanı."""

    def __init__(self, results_dir):
        self.path = os.path.join(results_dir, ".event_clock")

    def base_ms(self):
        last = 0
        try:
            with open(self.path) as fh:
                last = int(fh.read().strip() or 0)
        except (OSError, ValueError):
            pass
        return max(now_ms(), last + 60_000)

    def store(self, end_ms):
        with open(self.path, "w") as fh:
            fh.write(str(end_ms))


def _scenario_events(scfg, selected):
    events = []
    for ev in scfg.get("events", []):
        tls = selected[ev["target_tls"]]
        edges = tls["incoming_edges"]
        edge = edges[0] if ev.get("approach", "major") == "major" else edges[-1]
        lane_idx = min(int(ev.get("lane_index", 0)), edge["lanes"] - 1)
        events.append(dict(ev, lane=f"{edge['id']}_{lane_idx}", active=False, original=None))
    return events


def _apply_events(events, t):
    for ev in events:
        if not ev["active"] and ev["begin"] <= t < ev["end"]:
            if ev["type"] == "lane_slowdown":
                ev["original"] = traci.lane.getMaxSpeed(ev["lane"])
                traci.lane.setMaxSpeed(ev["lane"], float(ev["max_speed"]))
            elif ev["type"] == "lane_close":
                ev["original"] = traci.lane.getAllowed(ev["lane"])
                traci.lane.setAllowed(ev["lane"], ["authority"])
            ev["active"] = True
            print(f"[sim] t={t:.0f} olay başladı: {ev['type']} {ev['lane']}", flush=True)
        elif ev["active"] and t >= ev["end"]:
            if ev["type"] == "lane_slowdown":
                traci.lane.setMaxSpeed(ev["lane"], ev["original"])
            elif ev["type"] == "lane_close":
                traci.lane.setAllowed(ev["lane"], list(ev["original"] or []))
            ev["active"] = False
            print(f"[sim] t={t:.0f} olay bitti: {ev['type']} {ev['lane']}", flush=True)


def parse_tripinfo(path, duration):
    """Ortalamalar yola çıkan TÜM araçları kapsar (koşu sonunda yolda kalanlar dahil);
    throughput yalnızca varışını tamamlayanlardan hesaplanır."""
    n = 0
    arrived = 0
    s = {"duration": 0.0, "waitingTime": 0.0, "waitingCount": 0.0, "timeLoss": 0.0, "routeLength": 0.0}
    for _ev, el in ET.iterparse(path, events=("end",)):
        if el.tag == "tripinfo":
            n += 1
            if float(el.get("arrival", -1)) >= 0:
                arrived += 1
            for k in s:
                s[k] += float(el.get(k, 0))
            el.clear()
    d = max(n, 1)
    return {
        "vehicles_arrived": arrived,
        "vehicles_unfinished": n - arrived,
        "throughput_veh_h": round(arrived / duration * 3600.0, 1),
        "avg_travel_time_s": round(s["duration"] / d, 2),
        "avg_waiting_time_s": round(s["waitingTime"] / d, 2),
        "avg_time_loss_s": round(s["timeLoss"] / d, 2),
        "avg_stops": round(s["waitingCount"] / d, 3),
        "avg_speed_ms": round(s["routeLength"] / s["duration"], 3) if s["duration"] > 0 else 0.0,
    }


def run_once(cfg, scenario, seed, mode, net_file, rou_file, selected, bus: KafkaBus):
    sim = cfg["simulation"]
    duration = float(sim["duration_s"])
    step = float(sim["step_length_s"])
    pub_every = max(1, int(round(float(sim["publish_interval_s"]) / step)))
    speed = float(sim["speed_factor"] or 0)

    run_id = f"{scenario}-s{seed}-{mode}-{datetime.now().strftime('%Y%m%d%H%M%S')}"
    run_dir = os.path.join(sim["results_dir"], "runs", run_id)
    os.makedirs(run_dir, exist_ok=True)
    tripinfo = os.path.join(run_dir, "tripinfo.xml")

    cmd = [
        binary("sumo"), "-n", net_file, "-r", rou_file,
        "--seed", str(seed), "--begin", "0", "--end", str(int(duration)),
        "--step-length", str(step),
        "--time-to-teleport", str(sim["time_to_teleport_s"]),
        "--tripinfo-output", tripinfo,
        "--tripinfo-output.write-unfinished", "true",
        "--no-step-log", "true", "--no-warnings", "true",
        "--duration-log.disable", "true",
    ]
    traci.start(cmd, label=run_id)
    traci.switch(run_id)

    tls_ids = [t["id"] for t in selected]
    plans = {tid: TLSPlans(tid, cfg["plans"]) for tid in tls_ids}
    with open(os.path.join(run_dir, "plans.json"), "w", encoding="utf-8") as fh:
        json.dump({tid: p.describe() for tid, p in plans.items()}, fh, indent=2)

    events = _scenario_events(cfg["scenarios"][scenario], selected)
    if mode == "adaptive":
        bus.open_control_consumer()

    clock = EventClock(sim["results_dir"])
    base_ms = clock.base_ms()
    wall_start = time.time()
    records = 0
    switches = 0
    teleports = 0
    q_sum, q_samples, q_max = 0.0, 0, 0
    undeparted = 0
    step_i = 0
    print(f"[sim] koşu başladı run_id={run_id} kavşaklar={tls_ids}", flush=True)

    try:
        while traci.simulation.getTime() < duration:
            traci.simulationStep()
            step_i += 1
            t = traci.simulation.getTime()
            teleports += traci.simulation.getStartingTeleportNumber()
            _apply_events(events, t)

            # ---- karar servisinden gelen kontrol komutları ----
            for cmd_msg in bus.poll_control():
                if cmd_msg.get("run_id") != run_id:
                    continue
                tid = cmd_msg.get("tls_id")
                if tid not in plans:
                    continue
                old = plans[tid].active
                if plans[tid].apply(cmd_msg.get("plan", "")):
                    switches += 1
                    applied = now_ms()
                    produced = int(cmd_msg.get("max_produced_ts_ms") or applied)
                    bus.send("events", {
                        "run_id": run_id, "scenario": scenario, "mode": mode, "tls_id": tid,
                        "old_plan": old, "new_plan": cmd_msg["plan"],
                        "reason": cmd_msg.get("reason", ""), "level": cmd_msg.get("level", ""),
                        "window_end_sim": float(cmd_msg.get("window_end_sim", 0)), "sim_time": t,
                        "produced_ts_ms": produced,
                        "spark_emit_ts_ms": int(cmd_msg.get("spark_emit_ts_ms") or 0),
                        "decision_ts_ms": int(cmd_msg.get("decision_ts_ms") or 0),
                        "applied_ts_ms": applied,
                        "e2e_latency_ms": applied - produced,
                    }, key=tid)
                    print(f"[sim] t={t:.0f} {tid}: {old} -> {cmd_msg['plan']} ({cmd_msg.get('reason','')}) "
                          f"e2e={applied - produced} ms", flush=True)

            # ---- ölçüm yayınlama ----
            if step_i % pub_every == 0:
                ev_ts = base_ms + int(t * 1000)
                for tid, p in plans.items():
                    phase_idx = traci.trafficlight.getPhase(tid)
                    tls_halt = 0
                    for lane in p.lanes:
                        veh = traci.lane.getLastStepVehicleNumber(lane)
                        halt = traci.lane.getLastStepHaltingNumber(lane)
                        tls_halt += halt
                        bus.send("raw", {
                            "run_id": run_id, "scenario": scenario, "mode": mode,
                            "tls_id": tid, "lane_id": lane, "phase_group": p.lane_group[lane],
                            "n_groups": p.n_groups, "plan": p.active, "phase_index": phase_idx,
                            "sim_time": t, "event_ts_ms": ev_ts, "produced_ts_ms": now_ms(),
                            "vehicle_count": veh, "halting": halt,
                            "mean_speed": traci.lane.getLastStepMeanSpeed(lane),
                            # TraCI 0-1 arası oran verir; eşikler ve dashboard yüzde kullanır
                            "occupancy": min(traci.lane.getLastStepOccupancy(lane) * 100.0, 100.0),
                            "waiting_time": traci.lane.getWaitingTime(lane),
                            "lane_length": traci.lane.getLength(lane),
                        }, key=tid)
                        records += 1
                    q_sum += tls_halt
                    q_max = max(q_max, tls_halt)
                q_samples += 1

            if speed > 0:
                lag = wall_start + t / speed - time.time()
                if lag > 0:
                    time.sleep(lag)
        undeparted = len(traci.simulation.getPendingVehicles())
    finally:
        traci.close()
        bus.close()
        clock.store(base_ms + int(duration * 1000))

    wall = time.time() - wall_start
    summary = {
        "run_id": run_id, "scenario": scenario, "seed": seed, "mode": mode,
        "duration_s": duration, **parse_tripinfo(tripinfo, duration),
        "avg_queue_veh": round(q_sum / max(q_samples, 1) / max(len(tls_ids), 1), 3),
        "max_queue_veh": q_max,
        "vehicles_undeparted": undeparted,
        "teleports": teleports, "plan_switches": switches,
        "records_sent": records, "wall_time_s": round(wall, 1),
        "records_per_s": round(records / wall, 1) if wall > 0 else 0.0,
    }
    with open(os.path.join(run_dir, "summary.json"), "w", encoding="utf-8") as fh:
        json.dump(summary, fh, indent=2)
    print(f"[sim] koşu bitti: {json.dumps(summary, ensure_ascii=False)}", flush=True)
    return summary
