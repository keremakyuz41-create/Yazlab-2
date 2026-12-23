"""OpenStreetMap -> SUMO ağı dönüşümü ve kontrol edilecek kavşakların seçimi.

Çıktılar (network.output_dir altında):
  net.net.xml          SUMO ağı
  selected_tls.json    seçilen bağlantılı sinyalize kavşaklar ve giriş yolları
"""
import json
import math
import os
import re
import subprocess
import sys

import sumolib

from common.config_loader import load_config
from sumo_env import binary


def run_netconvert(osm_file: str, net_file: str, cycle: int):
    cmd = [
        binary("netconvert"),
        "--osm-files", osm_file,
        "-o", net_file,
        "--keep-edges.by-vclass", "passenger",
        "--remove-edges.isolated",
        "--geometry.remove",
        "--ramps.guess",
        "--roundabouts.guess",
        "--junctions.join",
        "--tls.guess-signals",
        "--tls.join",
        "--tls.default-type", "static",
        "--tls.cycle.time", str(cycle),
        "--edges.join",
        "--no-turnarounds", "true",
        "--output.street-names",
        "--output.original-names",
        "--osm.elevation", "false",
        "--no-warnings",
    ]
    print("[network] netconvert çalışıyor...", flush=True)
    subprocess.run(cmd, check=True)


def apply_tls_programs(net_file: str, programs: dict):
    """Config'te verilen faz dizilerini ağ dosyasındaki ilgili tlLogic'in yerine yazar."""
    if not programs:
        return
    with open(net_file, encoding="utf-8") as fh:
        xml = fh.read()
    for tls_id, phases in programs.items():
        pat = re.compile(r'(<tlLogic id="' + re.escape(tls_id) + r'"[^>]*>)(.*?)(\n\s*</tlLogic>)', re.S)
        m = pat.search(xml)
        if not m:
            raise RuntimeError(f"network.tls_programs: {tls_id} ağda yok")
        n_links = len(re.search(r'state="([^"]+)"', m.group(2)).group(1))
        if any(len(p["state"]) != n_links for p in phases):
            raise RuntimeError(f"network.tls_programs: {tls_id} için {n_links} karakterlik state gerekli")
        body = "".join(f'\n        <phase duration="{p["duration"]}" state="{p["state"]}"/>' for p in phases)
        xml = xml[:m.start()] + m.group(1) + body + m.group(3) + xml[m.end():]
        print(f"[network] {tls_id}: sinyal programı config'ten alındı", flush=True)
    with open(net_file, "w", encoding="utf-8", newline="\n") as fh:
        fh.write(xml)


def _tls_info(tls):
    conns = tls.getConnections()  # [(inLane, outLane, linkIndex)]
    in_edges = {}
    xs, ys = [], []
    for in_lane, _out, _idx in conns:
        e = in_lane.getEdge()
        in_edges[e.getID()] = e
        x, y = e.getToNode().getCoord()
        xs.append(x)
        ys.append(y)
    incoming = sorted(
        (
            {
                "id": e.getID(),
                "name": e.getName() or "",
                "lanes": e.getLaneNumber(),
                "priority": e.getPriority(),
                "length": round(e.getLength(), 1),
            }
            for e in in_edges.values()
        ),
        key=lambda d: (-d["lanes"], -d["priority"], -d["length"]),
    )
    return {
        "id": tls.getID(),
        "x": sum(xs) / len(xs) if xs else 0.0,
        "y": sum(ys) / len(ys) if ys else 0.0,
        "links": len(conns),
        "incoming_edges": incoming,
    }


def select_tls(net, ncfg):
    infos = [_tls_info(t) for t in net.getTrafficLights()]
    by_id = {i["id"]: i for i in infos}
    if ncfg.get("tls_ids"):
        return [by_id[t] for t in ncfg["tls_ids"]]

    cands = [i for i in infos if i["links"] >= ncfg["min_links_per_tls"] and len(i["incoming_edges"]) >= 2]
    if len(cands) < ncfg["num_tls"]:
        raise RuntimeError(f"Yeterli sinyalize kavşak yok: {len(cands)} < {ncfg['num_tls']}")

    def dist(a, b):
        return math.hypot(a["x"] - b["x"], a["y"] - b["y"])

    radius = ncfg["cluster_radius_m"]
    # en çok komşusu olan kavşak küme merkezi olur
    seed = max(cands, key=lambda c: (sum(1 for o in cands if o is not c and dist(c, o) <= radius), c["links"]))
    chosen = [seed]
    while len(chosen) < ncfg["num_tls"]:
        rest = [c for c in cands if c not in chosen]
        nxt = min(rest, key=lambda c: min(dist(c, s) for s in chosen))
        chosen.append(nxt)
    return chosen


def ensure_network(cfg, force=False):
    ncfg = cfg["network"]
    out = ncfg["output_dir"]
    os.makedirs(out, exist_ok=True)
    net_file = os.path.join(out, "net.net.xml")
    sel_file = os.path.join(out, "selected_tls.json")
    if not force and os.path.exists(net_file) and os.path.exists(sel_file):
        return net_file, sel_file

    run_netconvert(ncfg["osm_file"], net_file, ncfg["default_cycle_s"])
    apply_tls_programs(net_file, ncfg.get("tls_programs") or {})
    net = sumolib.net.readNet(net_file)
    chosen = select_tls(net, ncfg)
    with open(sel_file, "w", encoding="utf-8") as fh:
        json.dump({"network": ncfg["name"], "tls": chosen}, fh, indent=2, ensure_ascii=False)
    print("[network] Seçilen kavşaklar:")
    for i, t in enumerate(chosen):
        names = sorted({e["name"] for e in t["incoming_edges"] if e["name"]})
        print(f"  [{i}] {t['id']}  links={t['links']}  girişler={len(t['incoming_edges'])}  {', '.join(names)}")
    return net_file, sel_file


if __name__ == "__main__":
    ensure_network(load_config(), force="--force" in sys.argv)
