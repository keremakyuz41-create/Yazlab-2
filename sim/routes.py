"""Senaryo + tohum için tekrarlanabilir sentetik trafik talebi üretimi.

1) Ağın kenar (fringe) giriş/çıkış yolları arasında Poisson geliş süreçli
   arka plan yolculukları üretilir.
2) Senaryodaki extra_flows için hedef kavşak yaklaşımından geçmeye zorlanan
   (via) ek yolculuklar eklenir.
3) duarouter ile rotalar hesaplanır. Aynı (senaryo, tohum) için rota dosyası
   bir kez üretilir ve sabit/adaptif koşularda AYNEN kullanılır (adil kıyas).
"""
import json
import os
import random
import subprocess
from xml.sax.saxutils import quoteattr

import sumolib

from sumo_env import binary


def _fringe_edges(net):
    edges = [e for e in net.getEdges() if e.allows("passenger")]
    sources = [e for e in edges if not e.getIncoming() and e.getLength() > 20]
    sinks = [e for e in edges if not e.getOutgoing() and e.getLength() > 20]
    if len(sources) < 3 or len(sinks) < 3:  # kapalı ağlarda yedek
        long_edges = [e for e in edges if e.getLength() > 60]
        sources = sources if len(sources) >= 3 else long_edges
        sinks = sinks if len(sinks) >= 3 else long_edges
    # ağırlık: şerit sayısı (ana arterlere daha çok talep)
    return sources, sinks


def _upstream(edge, hops=3):
    cur = edge
    for _ in range(hops):
        ins = [e for e in cur.getIncoming() if e.allows("passenger") and e.getFromNode() != cur.getToNode()]
        if not ins:
            break
        cur = max(ins, key=lambda e: e.getLength())
    return cur


def pick_approach(tls_info, approach):
    edges = tls_info["incoming_edges"]
    return edges[0] if approach == "major" else edges[-1]


def generate_routes(cfg, scenario_name, seed, net_file, selected):
    scfg = cfg["scenarios"][scenario_name]
    duration = cfg["simulation"]["duration_s"]
    out_dir = cfg["simulation"]["routes_dir"]
    os.makedirs(out_dir, exist_ok=True)
    base = os.path.join(out_dir, f"{scenario_name}_s{seed}")
    rou_file = base + ".rou.xml"
    meta_file = base + ".meta.json"
    if os.path.exists(rou_file):
        return rou_file

    rng = random.Random(seed)
    net = sumolib.net.readNet(net_file)
    sources, sinks = _fringe_edges(net)
    src_w = [e.getLaneNumber() for e in sources]
    snk_w = [e.getLaneNumber() for e in sinks]

    trips = []
    t = 0.0
    period = float(scfg["base_period_s"])
    while True:
        t += rng.expovariate(1.0 / period)
        if t >= duration:
            break
        s = rng.choices(sources, weights=src_w)[0]
        d = rng.choices(sinks, weights=snk_w)[0]
        if s.getID() == d.getID():
            continue
        trips.append((t, s.getID(), d.getID(), None))

    extra_meta = []
    for fl in scfg.get("extra_flows", []):
        tls = selected[fl["target_tls"]]
        target = net.getEdge(pick_approach(tls, fl["approach"])["id"])
        start = _upstream(target)
        t = float(fl["begin"])
        while True:
            t += rng.expovariate(1.0 / float(fl["period_s"]))
            if t >= fl["end"]:
                break
            d = rng.choices(sinks, weights=snk_w)[0]
            via = target.getID() if target.getID() != start.getID() else None
            trips.append((t, start.getID(), d.getID(), via))
        extra_meta.append({"tls": tls["id"], "target_edge": target.getID(), "start_edge": start.getID()})

    trips.sort(key=lambda x: x[0])
    trips_file = base + ".trips.xml"
    with open(trips_file, "w", encoding="utf-8") as fh:
        fh.write('<routes>\n  <vType id="car" vClass="passenger" sigma="0.5"/>\n')
        for i, (dep, frm, to, via) in enumerate(trips):
            via_attr = f" via={quoteattr(via)}" if via else ""
            fh.write(f'  <trip id="v{i}" type="car" depart="{dep:.2f}" from={quoteattr(frm)} to={quoteattr(to)}{via_attr} departLane="best" departSpeed="max"/>\n')
        fh.write("</routes>\n")

    subprocess.run(
        [binary("duarouter"), "-n", net_file, "--route-files", trips_file, "-o", rou_file,
         "--ignore-errors", "--repair", "--seed", str(seed), "--no-warnings"],
        check=True,
    )
    with open(meta_file, "w", encoding="utf-8") as fh:
        json.dump({"scenario": scenario_name, "seed": seed, "trips": len(trips), "extra": extra_meta}, fh, indent=2)
    print(f"[routes] {scenario_name} seed={seed}: {len(trips)} yolculuk -> {rou_file}", flush=True)
    return rou_file
