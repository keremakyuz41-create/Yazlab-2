"""Deney sonuçlarının analizi: sabit vs adaptif karşılaştırma tabloları ve grafikleri.

Girdi : results/runs.csv (her koşu bir satır) + ClickHouse (gecikme/throughput)
Çıktı : results/summary.csv, results/comparison.csv, results/system_metrics.csv,
        results/comparison.md, results/plots/*.png
"""
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

from common.clickhouse_http import ClickHouseHTTP  # noqa: E402

# metrik -> (Türkçe ad, düşük mü iyi)
METRICS = {
    "avg_waiting_time_s": ("Ort. bekleme süresi (s)", True),
    "avg_queue_veh": ("Ort. kuyruk (araç/kavşak)", True),
    "avg_travel_time_s": ("Ort. seyahat süresi (s)", True),
    "avg_time_loss_s": ("Ort. zaman kaybı (s)", True),
    "avg_stops": ("Ort. duruş sayısı", True),
    "throughput_veh_h": ("Throughput (araç/saat)", False),
    "avg_speed_ms": ("Ort. hız (m/s)", False),
}


def _system_metrics(cfg, run_ids):
    try:
        ch = ClickHouseHTTP.from_config(cfg)
        ids = ",".join("'" + r.replace("'", "") + "'" for r in run_ids)
        lat = ch.query(f"""
            SELECT run_id, count() AS switches,
                   round(avg(e2e_latency_ms)) AS e2e_avg_ms,
                   round(quantile(0.95)(e2e_latency_ms)) AS e2e_p95_ms,
                   round(avg(applied_ts_ms - decision_ts_ms)) AS decision_to_apply_ms
            FROM control_events WHERE run_id IN ({ids}) GROUP BY run_id""")
        pipe = ch.query(f"""
            SELECT run_id, round(avg(pipeline_latency_ms)) AS pipeline_avg_ms,
                   round(quantile(0.95)(pipeline_latency_ms)) AS pipeline_p95_ms,
                   count() AS windows
            FROM tls_state WHERE run_id IN ({ids}) GROUP BY run_id""")
        cont = ch.query(f"""
            SELECT run_id, count() AS raw_records,
                   round(count() / greatest(dateDiff('second', min(ts), max(ts)), 1), 1) AS raw_rec_per_s,
                   max(gap) AS max_gap_s
            FROM (SELECT run_id, ts,
                         dateDiff('second', lagInFrame(ts, 1, ts) OVER (PARTITION BY run_id ORDER BY ts), ts) AS gap
                  FROM raw_lane WHERE run_id IN ({ids}))
            GROUP BY run_id""")
        # yalnızca bu koşuların çalıştığı zaman aralığı (önceki/yarıda kalan koşular karışmasın)
        spark = ch.query(f"""
            SELECT round(avg(processed_rows_per_second), 1) AS spark_rows_per_s,
                   round(max(processed_rows_per_second), 1) AS spark_rows_per_s_max,
                   round(avg(batch_duration_ms)) AS spark_batch_ms
            FROM pipeline_stats WHERE batch_id >= 0 AND num_input_rows > 0
              AND ts >= (SELECT min(ts) FROM raw_lane WHERE run_id IN ({ids}))
              AND ts <= (SELECT max(ts) FROM raw_lane WHERE run_id IN ({ids}))""")
    except Exception as exc:
        print(f"[analyze] ClickHouse sistem metrikleri alınamadı: {exc}")
        return None, None
    if not cont:  # bu koşular başka bir bilgisayarda yapılmış, ClickHouse'ta kayıtları yok
        return None, None
    df = pd.DataFrame({"run_id": run_ids})
    for part in (lat, pipe, cont):
        if part:
            df = df.merge(pd.DataFrame(part), on="run_id", how="left")
    # Spark ortalaması yalnızca bütün koşular bu ClickHouse'ta varsa anlamlıdır
    return df, (spark[0] if spark and len(cont) == len(run_ids) else None)


def analyze(cfg):
    res = cfg["simulation"]["results_dir"]
    path = os.path.join(res, "runs.csv")
    if not os.path.exists(path):
        print("[analyze] results/runs.csv yok, önce deneyleri çalıştırın.")
        return
    runs = pd.read_csv(path)
    # aynı (senaryo, tohum, mod) birden çok koşulduysa en sonuncusu kullanılır
    runs = runs.drop_duplicates(subset=["scenario", "seed", "mode"], keep="last")
    plots = os.path.join(res, "plots")
    os.makedirs(plots, exist_ok=True)

    cols = list(METRICS) + ["teleports", "plan_switches", "records_per_s"]
    summary = runs.groupby(["scenario", "mode"])[cols].agg(["mean", "std"]).round(3)
    summary.columns = [f"{a}_{b}" for a, b in summary.columns]
    summary.to_csv(os.path.join(res, "summary.csv"))

    means = runs.groupby(["scenario", "mode"])[list(METRICS)].mean()
    rows = []
    for scen in means.index.get_level_values(0).unique():
        if (scen, "fixed") not in means.index or (scen, "adaptive") not in means.index:
            continue
        f, a = means.loc[(scen, "fixed")], means.loc[(scen, "adaptive")]
        for m, (label, lower_better) in METRICS.items():
            if f[m] == 0:
                imp = 0.0
            else:
                imp = (f[m] - a[m]) / f[m] * 100 if lower_better else (a[m] - f[m]) / f[m] * 100
            rows.append({"scenario": scen, "metric": label, "fixed": round(f[m], 3),
                         "adaptive": round(a[m], 3), "improvement_pct": round(imp, 2)})
    comp = pd.DataFrame(rows)
    comp.to_csv(os.path.join(res, "comparison.csv"), index=False)

    sysdf, spark = _system_metrics(cfg, runs["run_id"].tolist())
    sys_path = os.path.join(res, "system_metrics.csv")
    old = pd.read_csv(sys_path).set_index("run_id") if os.path.exists(sys_path) else None
    if sysdf is not None:
        sysdf = runs[["run_id", "scenario", "seed", "mode", "records_per_s"]].merge(sysdf, on="run_id", how="left")
        if old is not None:  # ClickHouse'ta olmayan koşuların kayıtlı değerleri korunur
            order = list(sysdf.columns) + [c for c in old.columns if c not in sysdf.columns]
            sysdf = sysdf.set_index("run_id").combine_first(old).loc[runs["run_id"]].reset_index()[order]
        sysdf.to_csv(sys_path, index=False)
    elif old is not None and runs["run_id"].isin(old.index).all():
        sysdf = old.loc[runs["run_id"]].reset_index()

    # ---- grafikler ----
    scen_order = list(dict.fromkeys(runs["scenario"]))
    for m, (label, _lb) in METRICS.items():
        piv = runs.groupby(["scenario", "mode"])[m].agg(["mean", "std"]).unstack("mode")
        piv = piv.reindex(scen_order)
        fig, ax = plt.subplots(figsize=(8, 4.5))
        modes = [x for x in ("fixed", "adaptive") if x in piv["mean"].columns]
        width = 0.38
        xs = range(len(piv))
        for j, mode in enumerate(modes):
            ax.bar([x + (j - 0.5) * width for x in xs], piv["mean"][mode], width,
                   yerr=piv["std"][mode].fillna(0), capsize=3,
                   label="Sabit zamanlı" if mode == "fixed" else "Adaptif (eşik)",
                   color="#8a8f98" if mode == "fixed" else "#2f7d5b")
        ax.set_xticks(list(xs))
        ax.set_xticklabels(piv.index)
        ax.set_ylabel(label)
        ax.set_title(f"{label} – sabit vs adaptif (ortalama ± std, n=tohum)")
        ax.legend()
        ax.grid(axis="y", alpha=0.3)
        fig.tight_layout()
        fig.savefig(os.path.join(plots, f"{m}.png"), dpi=130)
        plt.close(fig)

    if not comp.empty:
        piv = comp.pivot(index="metric", columns="scenario", values="improvement_pct")
        fig, ax = plt.subplots(figsize=(9, 4.8))
        piv.plot(kind="barh", ax=ax)
        ax.axvline(0, color="black", lw=0.8)
        ax.set_xlabel("İyileşme (%) – pozitif: adaptif daha iyi")
        ax.set_title("Adaptif kontrolün sabit zamanlıya göre yüzde iyileşmesi")
        ax.grid(axis="x", alpha=0.3)
        fig.tight_layout()
        fig.savefig(os.path.join(plots, "improvement_pct.png"), dpi=130)
        plt.close(fig)

    # ---- markdown rapor tablosu ----
    md_path = os.path.join(res, "comparison.md")
    old_spark = []
    if os.path.exists(md_path):
        with open(md_path, encoding="utf-8") as fh:
            old_spark = [ln.strip() for ln in fh if ln.startswith("Spark:")]
    lines = ["# Deney Sonuçları (otomatik üretildi)", "",
             f"Koşu sayısı: {len(runs)}  |  Tohumlar: {sorted(runs['seed'].unique().tolist())}", "",
             "## Sabit zamanlı vs adaptif (tohum ortalamaları)", "",
             "| Senaryo | Metrik | Sabit | Adaptif | İyileşme % |", "|---|---|---:|---:|---:|"]
    for r in rows:
        lines.append(f"| {r['scenario']} | {r['metric']} | {r['fixed']} | {r['adaptive']} | {r['improvement_pct']} |")
    if sysdf is not None:
        lines += ["", "## Sistem metrikleri (koşu başına)", "",
                  "| Koşu | Mod | Kayıt/s (üretici) | Pencere gecikmesi ort/p95 (ms) | Uçtan uca gecikme ort/p95 (ms) | Plan değişimi | Maks. veri boşluğu (s) |",
                  "|---|---|---:|---:|---:|---:|---:|"]
        for _, r in sysdf.iterrows():
            def g(k):
                v = r.get(k)
                if pd.isna(v):
                    return "-"
                return int(v) if isinstance(v, float) and v.is_integer() else v
            lines.append(f"| {r['run_id']} | {r['mode']} | {g('records_per_s')} | {g('pipeline_avg_ms')}/{g('pipeline_p95_ms')} | "
                         f"{g('e2e_avg_ms')}/{g('e2e_p95_ms')} | {g('switches')} | {g('max_gap_s')} |")
    if spark:
        lines += ["", f"Spark: ortalama işlenen kayıt/s = {spark.get('spark_rows_per_s')}, "
                      f"maks = {spark.get('spark_rows_per_s_max')}, ortalama mikro-batch süresi = {spark.get('spark_batch_ms')} ms"]
    elif old_spark:
        lines += ["", old_spark[0]]
    lines += ["", "Grafikler: `results/plots/` klasöründe."]
    with open(md_path, "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")
    print("\n".join(lines))
