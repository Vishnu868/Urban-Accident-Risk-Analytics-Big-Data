"""Explanatory diagrams for REPORT.md and the project guide.

    python scripts/make_guide_figures.py   -> docs/figures/guide_*.png
"""
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch  # noqa: E402

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from config import FIGURES  # noqa: E402

C = {"src": "#257de0", "ing": "#f47230", "store": "#00b894", "proc": "#6a4ce2", "ml": "#ec4647",
     "out": "#008a17", "grey": "#8c8c8c", "yel": "#f2a600"}


def box(ax, x, y, w, h, text, color, fs=8.6, alpha=0.16, bold=False):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.08", fc=color, ec=color,
                                alpha=alpha, lw=0))
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.08", fc="none", ec=color,
                                lw=1.3))
    ax.text(x + w / 2, y + h / 2, text, ha="center", va="center", fontsize=fs, color="#1f2328",
            fontweight="bold" if bold else "normal")


def arrow(ax, x1, y1, x2, y2, color="#555", ls="-", rad=0.0):
    ax.add_patch(FancyArrowPatch((x1, y1), (x2, y2), arrowstyle="-|>", mutation_scale=11, color=color, lw=1.1,
                                 linestyle=ls, connectionstyle=f"arc3,rad={rad}"))


def canvas(w, h):
    fig, ax = plt.subplots(figsize=(w, h))
    ax.set_xlim(0, w)
    ax.set_ylim(0, h)
    ax.axis("off")
    return fig, ax


def save(fig, name):
    os.makedirs(FIGURES, exist_ok=True)
    fig.savefig(os.path.join(FIGURES, name), dpi=150, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    print("wrote", name)


def architecture():
    fig, ax = canvas(14, 7.2)
    for x, t in [(1.1, "1. Sources (real)"), (3.75, "2. Ingestion"), (6.35, "3. Storage / batch layer"),
                 (9.45, "4. ML (Spark MLlib)"), (12.6, "5. Serving")]:
        ax.text(x, 6.95, t, ha="center", fontsize=10, fontweight="bold", color="#333")
    srcs = [(5.6, "Chicago Traffic Crashes\n878k police reports\n2018-2025"),
            (4.2, "CTA Traffic Tracker\nbus-GPS speeds, 29 regions\nevery 10 min"),
            (2.8, "Open-Meteo ERA5\nhourly weather\n70k hours")]
    for y, t in srcs:
        box(ax, 0.1, y, 2.0, 1.05, t, C["src"], fs=8)
    box(ax, 2.8, 4.9, 1.9, 1.4, "Batch ingest\n(ingest.py)\nschema-on-read\n→ Parquet", C["ing"], fs=8)
    box(ax, 2.8, 2.6, 1.9, 1.5, "Kafka 4.2 (KRaft)\ntopics:\ncrash_reports\ntraffic_speed", C["ing"], fs=8)
    for y, _ in srcs:
        arrow(ax, 2.12, y + 0.52, 2.78, 5.6)
    arrow(ax, 2.12, 5.0, 2.78, 3.6, ls="--")
    arrow(ax, 2.12, 4.6, 2.78, 3.3, ls="--")
    ax.text(2.45, 2.35, "replay of real\n2025 test week", fontsize=7, color="#666", ha="center")
    box(ax, 5.2, 5.35, 2.3, 1.2, "Data lake (Parquet)\nbronze → silver → gold\n+ Hive metastore", C["store"], fs=8)
    box(ax, 5.2, 3.95, 2.3, 1.05, "Spark batch (local[4])\nclean · fuse · panels\nHiveQL analytics", C["proc"], fs=8)
    box(ax, 5.2, 2.75, 2.3, 0.9, "Hadoop MapReduce\n(streaming) cell counts", C["proc"], fs=8)
    box(ax, 5.2, 1.15, 2.3, 1.25, "Spark Structured\nStreaming (speed layer)\nwindows · watermark", C["proc"], fs=8)
    arrow(ax, 4.72, 5.6, 5.18, 5.9)
    arrow(ax, 6.35, 5.33, 6.35, 5.02)
    arrow(ax, 6.0, 5.02, 6.0, 5.33)
    arrow(ax, 4.72, 3.0, 5.18, 1.9)
    box(ax, 8.3, 5.0, 2.3, 1.45, "A · severity\nLogReg / RF / GBT\nP(injury | crash)", C["ml"], fs=8)
    box(ax, 8.3, 3.35, 2.3, 1.4, "B · cell-day hotspots\nLogReg / RF / GBT\nP(crash in 1 km cell)", C["ml"], fs=8)
    box(ax, 8.3, 1.7, 2.3, 1.4, "C · region-hour\nPoisson GLM / RF / GBT\nE[crashes next hour]", C["ml"], fs=8)
    for y in (5.7, 4.05, 2.4):
        arrow(ax, 7.52, 4.45, 8.28, y)
    arrow(ax, 8.3, 5.2, 7.52, 2.0, color=C["ml"], ls="--", rad=0.2)
    arrow(ax, 8.3, 1.9, 7.52, 1.6, color=C["ml"], ls="--")
    box(ax, 11.4, 5.0, 2.45, 1.45, "Hotspot map (Folium)\nGi* · KDE · forecasts", C["out"], fs=8)
    box(ax, 11.4, 3.35, 2.45, 1.4, "Risk dashboard (Plotly)\ntrends · weather · models", C["out"], fs=8)
    box(ax, 11.4, 1.15, 2.45, 1.7, "Real-time outputs\ntriage P(injury) per report\nzone risk + Poisson\nanomaly alerts", C["out"], fs=8)
    arrow(ax, 10.62, 4.05, 11.38, 5.6)
    arrow(ax, 10.62, 4.05, 11.38, 4.05)
    arrow(ax, 7.52, 1.8, 11.38, 2.0)
    ax.text(7.0, 0.35, "Lambda architecture: batch layer (left-centre) recomputes views and models from the full history; "
            "speed layer scores live events with the same models\n(dashed red arrows = trained MLlib models loaded by the streaming job; dashed black = real-data replay).", ha="center", fontsize=8.5, color="#444")
    save(fig, "guide_architecture.png")


def layers():
    fig, ax = canvas(13, 4.2)
    cols = [("Raw landing zone\n(CSV, data/raw)", "crashes_YYYY-MM.csv ×96\ncongestion_hourly ×94\nweather_hourly ×8\n589 MB", C["src"]),
            ("Bronze\n(typed Parquet)", "crashes_raw\nweather_hourly_raw\ncongestion_hourly_raw\ncongestion_regions\n155 MB", C["ing"]),
            ("Silver\n(cleaned, fused)", "crashes_clean (+ cell, region,\nweather, prev-hour speed)\nweather_hourly\ncongestion_hourly / typical", C["store"]),
            ("Gold\n(analysis-ready)", "region_hour_panel\n(29 regions × 68k h)\ncell_day_panel\n(668 cells × 2,557 d)", C["proc"]),
            ("Consumers", "HiveQL EDA · hotspots\nMLlib models A/B/C\nstreaming joins\ndashboards", C["ml"])]
    for i, (h, t, c) in enumerate(cols):
        x = 0.15 + i * 2.6
        box(ax, x, 2.55, 2.25, 1.0, h, c, fs=9, bold=True)
        box(ax, x, 0.35, 2.25, 1.95, t, c, fs=8, alpha=0.07)
        if i:
            arrow(ax, x - 0.34, 3.05, x - 0.02, 3.05)
    for i, t in enumerate(["ingest.py", "clean_fuse.py", "build_panels.py", "eda / models"]):
        ax.text(2.6 * (i + 1) + 0.0, 3.75, t, fontsize=7.5, color="#555", ha="center", family="monospace")
    save(fig, "guide_layers.png")


def mapreduce():
    fig, ax = canvas(13, 3.8)
    box(ax, 0.1, 1.2, 1.9, 1.5, "96 monthly\nCSV splits\n(878k lines)", C["src"], fs=8.5)
    for i, y in enumerate([2.6, 1.6, 0.6]):
        box(ax, 2.6, y, 1.9, 0.75, f"map task {i + 1}\nline → (cell, 1, inj, ksi)", C["ing"], fs=7.5)
        box(ax, 5.1, y, 1.7, 0.75, "combiner\nlocal sums", C["ing"], fs=7.5, alpha=0.08)
        arrow(ax, 2.02, 1.95, 2.58, y + 0.37)
        arrow(ax, 4.52, y + 0.37, 5.08, y + 0.37)
    box(ax, 7.4, 0.6, 1.6, 2.75, "shuffle\n& sort\nby cell_id", C["store"], fs=8.5)
    for y in (0.6, 1.6, 2.6):
        arrow(ax, 6.82, y + 0.37, 7.38, 1.95)
    for i, y in enumerate([2.1, 0.9]):
        box(ax, 9.6, y, 1.6, 0.9, f"reduce {i + 1}\nΣ per cell", C["proc"], fs=8)
        arrow(ax, 9.02, 1.95, 9.58, y + 0.45)
        arrow(ax, 11.22, y + 0.45, 11.58, 1.95)
    box(ax, 11.6, 1.2, 1.3, 1.5, "part-0000*\ncell → counts", C["out"], fs=8)
    save(fig, "guide_mapreduce.png")


def streaming():
    fig, ax = plt.subplots(figsize=(12, 3.4))
    rng = np.random.default_rng(3)
    t_speed = np.arange(0, 180, 10)
    ax.scatter(t_speed, np.full(len(t_speed), 1.0), marker="|", s=200, color=C["src"], label="traffic_speed (every 10 min)")
    t_crash = np.sort(rng.uniform(0, 180, 9))
    ax.scatter(t_crash, np.full(len(t_crash), 0.5), marker="x", s=50, color=C["ml"], label="crash_reports")
    for k, (a, b) in enumerate([(0, 60), (60, 120), (120, 180)]):
        ax.add_patch(plt.Rectangle((a, 0.2), b - a, 1.1, fill=False, ec="#6a4ce2", lw=1.2, ls="-"))
        ax.text((a + b) / 2, 1.42, f"1-hour window {k + 1}", ha="center", fontsize=8.5, color="#6a4ce2")
    ax.annotate("watermark = max event time − 30 min:\nlate events inside it still update the window",
                xy=(150, 0.25), xytext=(185, 0.0), fontsize=8, arrowprops=dict(arrowstyle="->", color="#666"))
    ax.set_xlim(-5, 260)
    ax.set_ylim(-0.3, 1.7)
    ax.set_yticks([])
    ax.set_xlabel("event time (minutes)")
    ax.legend(loc="upper right", fontsize=8, frameon=False)
    for s in ("top", "right", "left"):
        ax.spines[s].set_visible(False)
    save(fig, "guide_streaming_windows.png")


def splits():
    fig, ax = plt.subplots(figsize=(12, 1.8))
    for a, b, lab, c in [(2018, 2019, "warm-up\n(lags only)", C["grey"]), (2019, 2024, "train 2019-2023", C["src"]),
                         (2024, 2025, "validation 2024", C["yel"]), (2025, 2026, "test 2025", C["ml"])]:
        ax.barh(0, b - a, left=a, color=c, alpha=0.85, height=0.6)
        ax.text((a + b) / 2, 0, lab, ha="center", va="center", fontsize=9, color="white" if c != C["yel"] else "#111",
                fontweight="bold")
    ax.set_xlim(2018, 2026)
    ax.set_yticks([])
    ax.set_xticks(range(2018, 2027))
    for s in ("top", "right", "left"):
        ax.spines[s].set_visible(False)
    ax.set_title("Forward-in-time evaluation: models never see the future", fontsize=10)
    save(fig, "guide_splits.png")


def gi_concept():
    fig, ax = plt.subplots(1, 2, figsize=(9, 3.6))
    rng = np.random.default_rng(1)
    x = rng.poisson(4, (9, 9)).astype(float)
    x[3:6, 4:7] += 14
    ax[0].imshow(x, cmap="Blues")
    ax[0].add_patch(plt.Rectangle((3.5, 2.5), 3, 3, fill=False, ec=C["ml"], lw=2))
    ax[0].set_title("crash counts per cell\n(red: cell i + its 8 neighbours)", fontsize=9)
    from scipy.ndimage import uniform_filter
    loc = uniform_filter(x, 3, mode="constant") * 9
    z = (loc - x.mean() * 9) / (x.std() * np.sqrt((81 * 9 - 81) / 80))
    im = ax[1].imshow(z, cmap="RdBu_r", vmin=-6, vmax=6)
    ax[1].set_title("Gi* z-score: is the neighbourhood sum\nunusually high? (z > 1.96 → hot spot)", fontsize=9)
    fig.colorbar(im, ax=ax[1], fraction=0.045)
    for a in ax:
        a.set_xticks([])
        a.set_yticks([])
    save(fig, "guide_gi_concept.png")


if __name__ == "__main__":
    architecture()
    layers()
    mapreduce()
    streaming()
    splits()
    gi_concept()
