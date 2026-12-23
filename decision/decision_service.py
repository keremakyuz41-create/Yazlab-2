"""Eşik tabanlı karar servisi (analiz katmanından AYRI kontrol katmanı).

traffic.metrics'ten (Spark) kavşak/faz-grubu pencere göstergelerini okur,
her kavşak için pencere tamamlanınca:
  1. Şerit başına normalize göstergelerden yoğunluk seviyesi (LOW/MEDIUM/HIGH)
     belirler; HIGH'dan çıkışta hysteresis uygular.
  2. HIGH belirli sayıda ardışık pencere sürerse uygun planı seçer:
       - en yoğun faz grubunun kuyruk payı >= imbalance_ratio -> prio_<k>
       - aksi halde                                          -> high_balanced
     Normal seviyeye belirli sayıda ardışık pencere dönülürse -> fixed
  3. Minimum kontrol aralığı dolmuşsa traffic.control'e komut yazar.
Her pencere değerlendirmesi traffic.tls_state'e (dashboard) yazılır.
Makine öğrenmesi / pekiştirmeli öğrenme KULLANILMAZ.
"""
import json
import sys
import time
from dataclasses import dataclass, field

from confluent_kafka import Consumer, Producer

sys.path.insert(0, "/app")
from common.config_loader import load_config  # noqa: E402

LOW, MEDIUM, HIGH = "LOW", "MEDIUM", "HIGH"


@dataclass
class TLSState:
    level: str = LOW
    active_plan: str = "fixed"
    high_count: int = 0
    normal_count: int = 0
    last_switch_sim: float = -1e9
    pending: dict = field(default_factory=dict)   # window_end_ms -> {group: metrics}
    last_window_done: int = 0


def classify(ind, prev_level, th, hyst):
    """Şerit başına göstergelerden seviye. HIGH'dan çıkış (1-hyst) ile zorlaştırılır."""
    def over(name, key):
        return ind[name] >= th[name][key]

    is_high = over("queue_per_lane", "high") or over("avg_wait_s", "high") or over("occupancy_pct", "high")
    if prev_level == HIGH and not is_high:
        still = any(ind[n] >= th[n]["high"] * (1 - hyst) for n in th)
        if still:
            return HIGH
    if is_high:
        return HIGH
    is_low = all(ind[n] < th[n]["low"] for n in th)
    return LOW if is_low else MEDIUM


def combine(groups):
    """Faz grubu kayıtlarını kavşak düzeyinde birleştirir."""
    lanes = sum(max(g["lanes"], 1) for g in groups.values())
    veh = sum(g["vehicles"] for g in groups.values())
    queue = sum(g["queue"] for g in groups.values())
    wait = (sum(g["avg_wait_s"] * max(g["vehicles"], 1e-6) for g in groups.values())
            / max(sum(max(g["vehicles"], 1e-6) for g in groups.values()), 1e-6))
    speed = sum(g["avg_speed"] * max(g["lanes"], 1) for g in groups.values()) / lanes
    occ = sum(g["occupancy"] * max(g["lanes"], 1) for g in groups.values()) / lanes
    return {"lanes": lanes, "queue": queue, "vehicles": veh, "avg_wait_s": wait,
            "avg_speed": speed, "occupancy": occ,
            "queue_per_lane": queue / lanes, "occupancy_pct": occ}


class DecisionService:
    def __init__(self, cfg):
        self.cfg = cfg
        self.d = cfg["decision"]
        k = cfg["kafka"]
        self.topics = k["topics"]
        self.consumer = Consumer({
            "bootstrap.servers": k["bootstrap_servers"],
            "group.id": "decision-service",
            "auto.offset.reset": "latest",
            "enable.auto.commit": True,
        })
        self.producer = Producer({"bootstrap.servers": k["bootstrap_servers"], "linger.ms": 0})
        self.state = {}  # (run_id, tls_id) -> TLSState

    def send(self, topic_key, rec, key):
        self.producer.produce(self.topics[topic_key], json.dumps(rec).encode(), key=key)
        self.producer.poll(0)

    def on_metric(self, m):
        key = (m["run_id"], m["tls_id"])
        st = self.state.setdefault(key, TLSState(active_plan=m.get("plan") or "fixed"))
        w = int(m["window_end_ms"])
        if w <= st.last_window_done:
            return  # geç gelen kayıt
        st.pending.setdefault(w, {})[int(m["phase_group"])] = m
        n_groups = int(m.get("n_groups") or 1)
        # tüm faz grupları geldi ise ya da daha yeni bir pencere başladıysa değerlendir
        ready = [x for x in sorted(st.pending) if len(st.pending[x]) >= n_groups or x < max(st.pending)]
        for x in ready:
            self.evaluate(key, st, x, st.pending.pop(x))
            st.last_window_done = max(st.last_window_done, x)

    def evaluate(self, key, st, window_end_ms, groups):
        run_id, tls_id = key
        any_m = next(iter(groups.values()))
        mode = any_m["mode"]
        th, hyst = self.d["thresholds"], float(self.d["hysteresis"])
        ind = combine(groups)
        st.level = classify(ind, st.level, th, hyst)
        if any_m.get("plan"):
            st.active_plan = any_m["plan"] if mode == "fixed" else st.active_plan

        if st.level == HIGH:
            st.high_count += 1
            st.normal_count = 0
        else:
            st.normal_count += 1
            st.high_count = 0

        desired, reason = st.active_plan, ""
        if st.high_count >= int(self.d["high_consecutive_windows"]):
            total_q = ind["queue"]
            top_g, top = max(groups.items(), key=lambda kv: kv[1]["queue"])
            share = top["queue"] / total_q if total_q > 0 else 0.0
            if share >= float(self.d["imbalance_ratio"]):
                desired = f"prio_{top_g}"
                reason = f"HIGH x{st.high_count}, faz grubu {top_g} kuyruk payı %{share * 100:.0f}"
            else:
                desired = "high_balanced"
                reason = f"HIGH x{st.high_count}, dengeli yoğunluk (maks pay %{share * 100:.0f})"
        elif st.normal_count >= int(self.d["normal_consecutive_windows"]) and st.active_plan != "fixed":
            desired = "fixed"
            reason = f"{st.level} x{st.normal_count}, normale dönüş"

        sim_t = max(float(g["window_end_sim"]) for g in groups.values())
        max_prod = max(int(g["max_produced_ts_ms"]) for g in groups.values())
        spark_emit = max(int(g["spark_emit_ts_ms"]) for g in groups.values())
        now = int(time.time() * 1000)
        action = "none"
        if mode == "adaptive" and desired != st.active_plan:
            if sim_t - st.last_switch_sim >= float(self.d["min_control_interval_s"]):
                action = "switch"
                self.send("control", {
                    "run_id": run_id, "tls_id": tls_id, "plan": desired, "previous_plan": st.active_plan,
                    "reason": reason, "level": st.level, "window_end_sim": sim_t,
                    "max_produced_ts_ms": max_prod, "spark_emit_ts_ms": spark_emit, "decision_ts_ms": now,
                }, key=tls_id)
                print(f"[decision] {run_id} {tls_id} t={sim_t:.0f}: {st.active_plan} -> {desired} | {reason}",
                      flush=True)
                st.active_plan = desired
                st.last_switch_sim = sim_t
            else:
                action = "blocked_min_interval"

        self.send("tls_state", {
            "run_id": run_id, "scenario": any_m["scenario"], "mode": mode, "tls_id": tls_id,
            "window_end_ms": window_end_ms, "window_end_sim": sim_t,
            "level": st.level, "active_plan": st.active_plan, "desired_plan": desired, "action": action,
            "queue": round(ind["queue"], 3), "queue_per_lane": round(ind["queue_per_lane"], 3),
            "vehicles": round(ind["vehicles"], 3), "avg_wait_s": round(ind["avg_wait_s"], 3),
            "avg_speed": round(ind["avg_speed"], 3), "occupancy": round(ind["occupancy"], 3),
            "lanes": ind["lanes"], "groups": len(groups),
            "max_produced_ts_ms": max_prod, "spark_emit_ts_ms": spark_emit, "decision_ts_ms": now,
            "pipeline_latency_ms": now - max_prod,
        }, key=tls_id)

    def run(self):
        self.consumer.subscribe([self.topics["metrics"]])
        print("[decision] karar servisi dinliyor:", self.topics["metrics"], flush=True)
        while True:
            msg = self.consumer.poll(0.5)
            if msg is None or msg.error():
                continue
            try:
                self.on_metric(json.loads(msg.value()))
            except (ValueError, KeyError, TypeError) as exc:
                print(f"[decision] hatalı kayıt atlandı: {exc}", flush=True)
            if len(self.state) > 500:  # eski koşuların durumunu temizle
                for k in list(self.state)[:250]:
                    self.state.pop(k, None)


if __name__ == "__main__":
    DecisionService(load_config()).run()
