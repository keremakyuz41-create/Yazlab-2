"""Önceden tanımlı sinyal planlarının (TraCI program mantıkları) oluşturulması.

Her kavşağın netconvert tarafından üretilen sabit zamanlı programı temel alınır.
Tüm planlar AYNI faz dizisini (aynı yeşil/sarı/kırmızı durumlarını) kullanır;
yalnızca yeşil süreleri değişir. Bu sayede plan geçişi çakışan yeşil
oluşturmaz ve geçiş anında faz indeksi korunabilir.

Planlar:
  fixed          : orijinal sabit zamanlı plan (karşılaştırma tabanı)
  high_balanced  : tüm yeşiller uzatılır (yüksek ama dengeli talep)
  prio_<k>       : k. yeşil faz grubuna öncelik (dengesiz talep)
"""
import traci


def is_green(state: str) -> bool:
    return ("G" in state or "g" in state) and "y" not in state


def _clamp(v, lo, hi):
    return max(lo, min(hi, v))


class TLSPlans:
    def __init__(self, tls_id: str, pcfg: dict):
        self.tls_id = tls_id
        prog = traci.trafficlight.getProgram(tls_id)
        logics = traci.trafficlight.getAllProgramLogics(tls_id)
        base = next((l for l in logics if l.programID == prog), logics[0])
        self.phases = list(base.phases)
        self.green_idx = [i for i, p in enumerate(self.phases) if is_green(p.state)]
        if not self.green_idx:
            raise RuntimeError(f"{tls_id}: yeşil faz bulunamadı")

        mn, mx = pcfg["min_green_s"], pcfg["max_green_s"]
        base_d = [float(p.duration) for p in self.phases]

        def scaled(factors):
            d = list(base_d)
            for gi, f in factors.items():
                d[gi] = _clamp(round(base_d[gi] * f), min(mn, base_d[gi]), mx)
            return d

        self.plans = {"fixed": base_d,
                      "high_balanced": scaled({gi: pcfg["high_balanced_factor"] for gi in self.green_idx})}
        for k, gk in enumerate(self.green_idx):
            f = {gi: pcfg["priority_others_factor"] for gi in self.green_idx}
            f[gk] = pcfg["priority_factor"]
            self.plans[f"prio_{k}"] = scaled(f)

        for name, durs in self.plans.items():
            phases = [traci.trafficlight.Phase(d, p.state, d, d) for d, p in zip(durs, self.phases)]
            traci.trafficlight.setProgramLogic(tls_id, traci.trafficlight.Logic(name, 0, 0, phases))
        traci.trafficlight.setProgram(tls_id, "fixed")
        self.active = "fixed"

        # şerit -> faz grubu (o şeride ana yeşil veren ilk yeşil faz)
        links = traci.trafficlight.getControlledLinks(tls_id)
        self.lane_group = {}
        for marker in ("G", "g"):
            for k, gi in enumerate(self.green_idx):
                st = self.phases[gi].state
                for li, lk in enumerate(links):
                    if li < len(st) and st[li] == marker:
                        for conn in lk:
                            self.lane_group.setdefault(conn[0], k)
        self.lanes = []
        for ln in traci.trafficlight.getControlledLanes(tls_id):
            if ln not in self.lanes:
                self.lanes.append(ln)
                self.lane_group.setdefault(ln, 0)
        self.n_groups = len({self.lane_group[l] for l in self.lanes})

    def cycle(self, plan=None):
        return sum(self.plans[plan or self.active])

    def apply(self, plan: str) -> bool:
        if plan not in self.plans or plan == self.active:
            return False
        idx = traci.trafficlight.getPhase(self.tls_id)
        traci.trafficlight.setProgram(self.tls_id, plan)
        traci.trafficlight.setPhase(self.tls_id, idx)
        self.active = plan
        return True

    def describe(self):
        return {name: {"cycle_s": round(sum(d), 1), "greens": [d[i] for i in self.green_idx]}
                for name, d in self.plans.items()}
