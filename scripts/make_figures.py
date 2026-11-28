"""Static figures for REPORT.md and the PDF guide, drawn from results/ (no Spark needed).

    python scripts/make_figures.py            # real-data results -> docs/figures/*.png
"""
import json
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from matplotlib.colors import LinearSegmentedColormap  # noqa: E402

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from config import CELL_DLAT, CELL_DLNG, FIGURES, RAW, RESULTS  # noqa: E402

S = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
BLUES = LinearSegmentedColormap.from_list("blues", ["#f4f8fd", "#cce3fd", "#84b9f3", "#338ced", "#1b64be", "#0e3d7e"])
GI = {"hot spot 99%": "#b3191a", "hot spot 95%": "#ec4647", "hot spot 90%": "#f59a9a",
      "cold spot 90%": "#9dc8f7", "cold spot 95%": "#338ced", "cold spot 99%": "#1757ac"}
INK, INK2, GRID = "#191919", "#666666", "#e7e7e7"
plt.rcParams.update({"font.size": 9.5, "axes.edgecolor": "#c2c2c2", "axes.labelcolor": INK2, "xtick.color": INK2,
                     "ytick.color": INK2, "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.7,
                     "axes.spines.top": False, "axes.spines.right": False, "axes.titlesize": 10.5,
                     "axes.titleweight": "bold", "axes.titlecolor": INK, "legend.frameon": False,
                     "figure.dpi": 150, "savefig.bbox": "tight", "axes.axisbelow": True})
DOW = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"]


def R(path):
    return os.path.join(RESULTS, path)


def have(*paths):
    return all(os.path.exists(R(p)) for p in paths)


def save(fig, name):
    os.makedirs(FIGURES, exist_ok=True)
    fig.savefig(os.path.join(FIGURES, name), facecolor="white")
    plt.close(fig)
    print("wrote", name)


def nice(name):
    return (name.replace("__", " · ").replace("_", " ").replace("gbt", "GBT").replace("logistic regression", "LogReg")
            .replace("random forest", "RF"))


def temporal():
    if not have("eda/monthly_series.csv", "eda/hour_by_dow.csv"):
        return
    ms = pd.read_csv(R("eda/monthly_series.csv"))
    hd = pd.read_csv(R("eda/hour_by_dow.csv"))
    fig, ax = plt.subplots(1, 2, figsize=(12, 3.6), gridspec_kw={"width_ratios": [1.25, 1]})
    x = pd.to_datetime(ms.month)
    ax[0].plot(x, ms.crashes, color=S[0], lw=2, label="all crashes")
    ax[0].plot(x, ms.injury_crashes * 5, color=S[1], lw=2, label="injury crashes × 5")
    ax[0].set_title("Monthly reported crashes, Chicago 2019-2025")
    ax[0].legend(loc="lower left", ncol=2)
    ax[0].set_ylim(0)
    z = hd.pivot(index="dow", columns="hour", values="crashes").reindex(range(1, 8)).values
    im = ax[1].imshow(z, aspect="auto", cmap=BLUES)
    ax[1].set_yticks(range(7), DOW)
    ax[1].set_xticks(range(0, 24, 3))
    ax[1].set_xlabel("hour of day")
    ax[1].grid(False)
    ax[1].set_title("Crashes by hour × day of week")
    fig.colorbar(im, ax=ax[1], fraction=0.04, label="crashes")
    save(fig, "temporal_patterns.png")


def conditions():
    if not have("eda/weather_exposure_rate.csv", "eda/congestion_decile_rate.csv", "eda/lighting_condition.csv"):
        return
    we = pd.read_csv(R("eda/weather_exposure_rate.csv"))
    order = [s for s in ["dry", "fog", "light_rain", "heavy_rain", "snow"] if s in set(we.state)]
    we = we.set_index("state").loc[order].reset_index()
    cd = pd.read_csv(R("eda/congestion_decile_rate.csv"))
    tb = pd.read_csv(R("eda/temperature_band_rate.csv"))
    fig, ax = plt.subplots(1, 3, figsize=(13, 3.6))
    b = ax[0].bar(we.state.str.replace("_", " "), we.crashes_per_hour, color=S[0], width=0.6)
    for rect, h in zip(b, we.hours):
        ax[0].text(rect.get_x() + rect.get_width() / 2, rect.get_height(), f"{h:,} h", ha="center", va="bottom",
                   fontsize=8, color=INK2)
    ax[0].set_title("Crashes per hour of exposure (ERA5 state)")
    ax[0].set_ylabel("crashes / hour (city)")
    ax[1].plot(tb.t_band + 2.5, tb.crashes_per_hour, "o-", color=S[0], lw=2, ms=6)
    ax[1].set_xlabel("air temperature band (°C)")
    ax[1].set_title("Crash rate vs temperature")
    ax[2].plot(cd.decile, cd.crashes_per_region_hour, "o-", color=S[1], lw=2, ms=6)
    ax[2].set_xlabel("decile of previous-hour bus speed ÷ typical\n(1 = slowest / most congested)")
    ax[2].set_ylabel("crashes per region-hour")
    ax[2].set_title("Congestion (CTA bus GPS) vs crash rate")
    ax[2].set_xticks(range(1, 11))
    save(fig, "conditions_weather_congestion.png")


def severity_factors():
    if not have("eda/lighting_condition.csv", "eda/crash_type.csv", "eda/speed_limit.csv"):
        return
    li = pd.read_csv(R("eda/lighting_condition.csv"))
    ct = pd.read_csv(R("eda/crash_type.csv")).head(12)
    sl = pd.read_csv(R("eda/speed_limit.csv"))
    fig, ax = plt.subplots(1, 3, figsize=(13.5, 3.9), gridspec_kw={"width_ratios": [1, 1.5, 1]})
    li = li[li.crashes > 1000]
    ax[0].barh(li.lighting_condition.str.title(), li.injury_rate * 100, color=S[0], height=0.6)
    ax[0].invert_yaxis()
    ax[0].set_xlabel("injury crashes (%)")
    ax[0].set_title("Injury share by lighting")
    ct = ct.sort_values("injury_rate")
    ax[1].barh(ct.first_crash_type.str.title(), ct.injury_rate * 100, color=S[0], height=0.6)
    ax[1].set_xlabel("injury crashes (%)")
    ax[1].set_title("Injury share by first collision type (12 most common)")
    ax[2].plot(sl.speed_limit, sl.ksi_rate * 1000, "o-", color=S[7], lw=2, ms=6)
    ax[2].set_xlabel("posted speed limit (mph)")
    ax[2].set_ylabel("KSI crashes per 1,000 crashes")
    ax[2].set_title("Killed/seriously injured vs speed limit")
    save(fig, "severity_factors.png")


def hotspot_map():
    if not have("hotspots/cells.csv", "hotspots/kde.npz"):
        return
    cells = pd.read_csv(R("hotspots/cells.csv"))
    k = np.load(R("hotspots/kde.npz"))
    regs = pd.read_csv(os.path.join(RAW, "congestion", "regions.csv")) if os.path.exists(
        os.path.join(RAW, "congestion", "regions.csv")) else None
    fig, ax = plt.subplots(1, 2, figsize=(12, 7.2))
    d = k["density"]
    ax[0].imshow(np.where(d > d.max() * 0.01, d, np.nan), origin="lower", cmap=BLUES,
                 extent=[k["gx"].min(), k["gx"].max(), k["gy"].min(), k["gy"].max()], aspect=1 / np.cos(np.radians(41.85)))
    ax[0].set_title("Kernel density of crash locations (h = 400 m)")
    ns = cells[cells.gi_class == "not significant"]
    ax[1].scatter(ns.lng, ns.lat, s=17, marker="s", color="#e4e4e4", lw=0)
    for cls, col in GI.items():
        sub = cells[cells.gi_class == cls]
        if len(sub):
            ax[1].scatter(sub.lng, sub.lat, s=17, marker="s", color=col, lw=0, label=f"{cls} ({len(sub)})")
    if regs is not None:
        for r in regs.itertuples():
            for a in ax:
                a.add_patch(plt.Rectangle((r.west, r.south), r.east - r.west, r.north - r.south, fill=False,
                                          ec="#9c9c9c", lw=0.5))
    top = pd.read_csv(R("hotspots/top25_cells.csv")).head(10)
    for i, r in enumerate(top.itertuples(), 1):
        ax[1].annotate(str(i), (r.lng, r.lat), fontsize=7, color=INK, xytext=(3, 3), textcoords="offset points")
    ax[1].legend(loc="lower left", fontsize=8, markerscale=1.8)
    ax[1].set_title("Getis-Ord Gi* hot/cold spots on the 1 km grid (FDR 5%)")
    for a in ax:
        a.set_aspect(1 / np.cos(np.radians(41.85)))
        a.set_xlim(-87.95, -87.52)
        a.set_ylim(41.64, 42.03)
        a.grid(False)
        a.set_xlabel("longitude")
    ax[0].set_ylabel("latitude")
    save(fig, "hotspot_maps.png")


def severity_models():
    if not have("severity_injury/metrics.json", "severity_injury/test_predictions.npz"):
        return
    from sklearn.metrics import precision_recall_curve, roc_curve
    m = json.load(open(R("severity_injury/metrics.json")))
    z = np.load(R("severity_injury/test_predictions.npz"))
    keys = [k[:-3] for k in z.files if k.endswith("__y")]
    fig, ax = plt.subplots(1, 3, figsize=(16, 4.3), gridspec_kw={"width_ratios": [1, 1, 1.1], "wspace": 0.55})
    for i, k in enumerate(keys):
        y, p = z[k + "__y"], z[k + "__p"]
        fpr, tpr, _ = roc_curve(y, p)
        pr, rc, _ = precision_recall_curve(y, p)
        ls = "-" if k.endswith("full") else "--"
        col = S[["logistic_regression", "random_forest", "gbt"].index(k.split("__")[0])]
        auc = m["results"][k]["test"]["roc_auc"]
        ax[0].plot(fpr, tpr, ls, color=col, lw=1.8, label=f"{nice(k)} ({auc:.3f})")
        ax[1].plot(rc, pr, ls, color=col, lw=1.8, label=nice(k))
    ax[0].plot([0, 1], [0, 1], ":", color="#9c9c9c", lw=1)
    ax[1].axhline(m["positive_rate"]["test"], ls=":", color="#9c9c9c", lw=1)
    ax[0].set(xlabel="false-positive rate", ylabel="true-positive rate", title="ROC, test year 2025 (AUC)")
    ax[1].set(xlabel="recall", ylabel="precision", title="Precision-recall, test 2025")
    ax[0].legend(fontsize=7.5, loc="lower right")
    imp = m["results"].get("gbt__full", {}).get("feature_importance", {})
    if imp:
        items = list(imp.items())[:14][::-1]
        ax[2].barh([a for a, _ in items], [b for _, b in items], color=S[0], height=0.6)
        ax[2].set_title("GBT (full) feature importance")
    save(fig, "severity_models.png")


def risk_models():
    if not have("risk_cell_day/metrics.json", "risk_region_hour/metrics.json"):
        return
    cd = json.load(open(R("risk_cell_day/metrics.json")))
    rh = json.load(open(R("risk_region_hour/metrics.json")))
    fig, ax = plt.subplots(1, 3, figsize=(16.5, 4.3), gridspec_kw={"width_ratios": [1.1, 1, 1.1], "wspace": 0.6})
    names = list(cd["results"])
    w = 0.26
    for j, k in enumerate(["top1pct", "top5pct", "top10pct"]):
        vals = [cd["results"][n]["test_hotspot"][k]["hit_rate"] * 100 for n in names]
        ax[0].bar(np.arange(len(names)) + (j - 1) * w, vals, w * 0.92, color=S[j], label=k.replace("top", "top ")
                  .replace("pct", " % of cells"))
    ax[0].set_xticks(range(len(names)), [nice(n).replace("baseline ", "base: ") for n in names], rotation=20,
                     ha="right", fontsize=8)
    ax[0].set_ylabel("share of 2025 crashes captured (%)")
    ax[0].set_title("B · cell-day hotspot forecast: hit rate")
    ax[0].legend(fontsize=7.5, loc="upper center", bbox_to_anchor=(0.5, -0.22), ncol=3)
    th = pd.read_csv(R("risk_region_hour/test_by_hour.csv"))
    for i, (c, lab) in enumerate([("observed", "observed"), ("gbt", "GBT"), ("glm", "Poisson GLM"),
                                  ("seasonal", "seasonal baseline")]):
        ax[1].plot(th.hour, th[c], "-" if c != "seasonal" else ":", color=S[i], lw=2 if c == "observed" else 1.6,
                   label=lab)
    ax[1].set(xlabel="hour of day", ylabel="mean crashes per region-hour", title="C · region-hour forecast, 2025")
    ax[1].legend(fontsize=7.5)
    res = rh["results"]
    order = [k for k in ["baseline_seasonal_how", "baseline_last_week_rate", "poisson_glm", "random_forest", "gbt",
                         "gbt_no_weather", "gbt_no_congestion", "gbt_no_weather_no_congestion"] if k in res]
    vals = [res[k]["test"]["deviance_explained"] * 100 for k in order]
    cols = [S[1] if k.startswith("baseline") else (S[2] if k.startswith("gbt_no") else S[0]) for k in order]
    ax[2].barh([nice(k) for k in order][::-1], vals[::-1], color=cols[::-1], height=0.6)
    lo = min(vals)
    ax[2].set_xlim(max(0, lo - (max(vals) - lo) * 1.5), max(vals) + (max(vals) - lo) * 0.3)
    ax[2].set(xlabel="Poisson deviance explained, test 2025 (%)", title="C · models, baselines, fusion ablation")
    save(fig, "risk_models.png")


def streaming_and_scaling():
    have_b = have("benchmark/benchmark.json")
    have_s = have("streaming/summary.json")
    if not (have_b or have_s):
        return
    fig, ax = plt.subplots(1, 3, figsize=(14, 3.7))
    if have_b:
        b = pd.DataFrame(json.load(open(R("benchmark/benchmark.json")))["runs"])
        for i, wk in enumerate(["etl", "ml"]):
            c = b[(b.work == wk) & (b.scale == b[b.work == wk].scale.iloc[0])] if wk == "ml" else b[(b.work == wk) & (b.scale == 1.0)]
            c = c.sort_values("cores")
            if len(c):
                ax[0].plot(c.cores, c.seconds.iloc[0] / c.seconds, "o-", color=S[i], lw=2, ms=6,
                           label=f"{'ETL job' if wk == 'etl' else 'RF training'} ({c.seconds.iloc[0]:.0f}s on 1 core)")
        ax[0].plot([1, 4], [1, 4], ":", color="#9c9c9c", lw=1, label="ideal")
        ax[0].set(xlabel="local[k] cores", ylabel="speed-up", title="Strong scaling (fixed data)")
        ax[0].set_xticks([1, 2, 4])
        ax[0].legend(fontsize=7.5)
        e = b[(b.work == "etl") & (b.cores == 4)].sort_values("rows")
        ax[1].plot(e.rows / 1e6, e.seconds, "o-", color=S[0], lw=2, ms=6, label="ETL (cores = 4)")
        ax[1].set(xlabel="input crash records (millions)", ylabel="wall time (s)", title="Weak scaling: data volume")
        ax[1].legend(fontsize=7.5)
    if have_s:
        s = json.load(open(R("streaming/summary.json")))
        pr = pd.DataFrame(s.get("progress", []))
        if len(pr):
            for i, q in enumerate(sorted(pr["query"].unique())):
                sub = pr[(pr["query"] == q) & (pr.numInputRows > 0)]
                ax[2].scatter(sub.numInputRows, sub.durationMs / 1000, s=18, color=S[i], label=q)
            ax[2].set(xlabel="rows in micro-batch", ylabel="batch duration (s)",
                      title=f"Structured Streaming micro-batches ({s.get('source', '')})")
            ax[2].legend(fontsize=7.5)
    save(fig, "scaling_streaming.png")


def synthetic_sanity():
    p = os.path.join(RESULTS, "synthetic_sanity", "hotspots", "cells.csv")
    if not os.path.exists(p):
        return
    cells = pd.read_csv(p)
    fig, ax = plt.subplots(figsize=(5.4, 5.4))
    ns = cells[~cells.gi_class.str.startswith("hot")]
    ax.scatter(ns.lng, ns.lat, s=8, marker="s", color="#dcdcdc", lw=0)
    hot = cells[cells.gi_class.str.startswith("hot")]
    ax.scatter(hot.lng, hot.lat, s=8, marker="s", color=GI["hot spot 99%"], lw=0, label="detected Gi* hot cells")
    for i, (la, lo) in enumerate([(41.881, -87.630), (41.947, -87.655), (41.790, -87.700), (41.750, -87.590),
                                  (41.970, -87.760)]):
        ax.scatter(lo, la, s=90, facecolor="none", edgecolor=S[0], lw=1.8, label="injected centre" if i == 0 else None)
    ax.set_aspect(1 / np.cos(np.radians(41.85)))
    ax.legend(loc="lower left", fontsize=8)
    ax.grid(False)
    ax.set_title("SYNTHETIC sanity check: injected vs detected hotspots")
    save(fig, "synthetic_hotspots.png")


if __name__ == "__main__":
    for f in (temporal, conditions, severity_factors, hotspot_map, severity_models, risk_models,
              streaming_and_scaling, synthetic_sanity):
        f()
