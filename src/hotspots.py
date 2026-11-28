"""Spatial and spatio-temporal hotspot analysis on the ~1 km grid.

    python src/hotspots.py

1. Cell counts are aggregated in Spark (crashes, injury crashes, KSI, per year, dominant street).
2. Global Moran's I (queen contiguity) with a permutation test - is crash risk spatially clustered?
3. Local Getis-Ord Gi* z-scores for all crashes and for KSI crashes, Benjamini-Hochberg FDR control.
4. Emerging-hotspot trend: Mann-Kendall test of each cell's yearly counts 2019-2025.
5. Kernel density surface of crash locations (Gaussian KDE on a 200k-point sample).
Outputs: results/hotspots/{cells.csv, summary.json, kde.npz}.
"""
import json
import os

import numpy as np
import pandas as pd
from pyspark.sql import Window
from pyspark.sql import functions as F
from scipy import stats
from scipy.ndimage import gaussian_filter

from config import RESULTS, cell_center, spark_session

YEARS = list(range(2019, 2026))
KDE_LAT, KDE_LNG, KDE_STEP = (41.64, 42.03), (-87.95, -87.52), 0.002


def queen_neighbours(rows, cols):
    """Index lists of queen-contiguous neighbours (8-connectivity) among the given cells."""
    pos = {(r, c): i for i, (r, c) in enumerate(zip(rows, cols))}
    nb = []
    for r, c in zip(rows, cols):
        nb.append([pos[(r + dr, c + dc)] for dr in (-1, 0, 1) for dc in (-1, 0, 1)
                   if (dr, dc) != (0, 0) and (r + dr, c + dc) in pos])
    return nb


def morans_i(x, nb, perms=199, seed=0):
    x = np.asarray(x, float)
    z = x - x.mean()
    s0 = sum(len(n) for n in nb)
    lag = np.array([z[n].sum() if n else 0.0 for n in nb])
    i_obs = len(x) / s0 * (z * lag).sum() / (z ** 2).sum()
    rng = np.random.default_rng(seed)
    sims = []
    for _ in range(perms):
        zp = rng.permutation(z)
        lp = np.array([zp[n].sum() if n else 0.0 for n in nb])
        sims.append(len(x) / s0 * (zp * lp).sum() / (zp ** 2).sum())
    p = (1 + np.sum(np.array(sims) >= i_obs)) / (perms + 1)
    return float(i_obs), float(p), float(-1 / (len(x) - 1))


def getis_ord_gi_star(x, nb):
    """Gi* with binary weights over the cell itself plus its queen neighbours (Getis & Ord 1992)."""
    x = np.asarray(x, float)
    n, xbar = len(x), x.mean()
    s = np.sqrt((x ** 2).mean() - xbar ** 2)
    gi = np.empty(n)
    for i, nbr in enumerate(nb):
        idx = [i] + nbr
        wsum = len(idx)
        num = x[idx].sum() - xbar * wsum
        den = s * np.sqrt((n * wsum - wsum ** 2) / (n - 1))
        gi[i] = num / den if den > 0 else 0.0
    return gi


def bh_fdr(p, q=0.05):
    p = np.asarray(p)
    order = np.argsort(p)
    ranked = p[order] * len(p) / (np.arange(len(p)) + 1)
    adj = np.minimum.accumulate(ranked[::-1])[::-1]
    out = np.empty_like(adj)
    out[order] = np.minimum(adj, 1)
    return out


def classify(z, p_adj):
    lab = np.full(len(z), "not significant", dtype=object)
    for conf, zc in ((90, 1.645), (95, 1.96), (99, 2.576)):
        lab[(z >= zc) & (p_adj < 1 - conf / 100 + 1e-12)] = f"hot spot {conf}%"
        lab[(z <= -zc) & (p_adj < 1 - conf / 100 + 1e-12)] = f"cold spot {conf}%"
    return lab


def mann_kendall(series):
    tau, p = stats.kendalltau(np.arange(len(series)), series)
    return (0.0 if np.isnan(tau) else float(tau)), (1.0 if np.isnan(p) else float(p))


def main():
    spark = spark_session("UARA-hotspots")
    out = os.path.join(RESULTS, "hotspots")
    os.makedirs(out, exist_ok=True)
    c = spark.table("urban_mobility.crashes_clean").where("geo_valid = 1 AND year BETWEEN 2019 AND 2025")
    agg = (c.groupBy("cell_id", "cell_row", "cell_col")
           .agg(F.count("*").alias("crashes"), F.sum("label_injury").alias("injury_crashes"),
                F.sum("label_ksi").alias("ksi_crashes"), F.sum(F.coalesce("injuries_fatal", F.lit(0))).alias("fatalities"),
                *[F.sum((F.col("year") == y).cast("int")).alias(f"y{y}") for y in YEARS]))
    street = (c.where("street_name IS NOT NULL").groupBy("cell_id", "street_name").count()
              .withColumn("rk", F.row_number().over(Window.partitionBy("cell_id").orderBy(F.desc("count"))))
              .where("rk = 1").select("cell_id", F.col("street_name").alias("top_street")))
    cells = agg.join(street, "cell_id", "left").toPandas()
    # fine 2-D histogram of ALL crash locations for the binned kernel density estimate
    fine = (c.select(F.floor((F.col("lat") - KDE_LAT[0]) / KDE_STEP).alias("i"),
                     F.floor((F.col("lng") - KDE_LNG[0]) / KDE_STEP).alias("j"))
            .groupBy("i", "j").count().toPandas())
    spark.stop()

    cells = cells.sort_values(["cell_row", "cell_col"]).reset_index(drop=True)
    centers = [cell_center(r, k) for r, k in zip(cells.cell_row, cells.cell_col)]
    cells["lat"], cells["lng"] = [a for a, _ in centers], [b for _, b in centers]
    nb = queen_neighbours(cells.cell_row.tolist(), cells.cell_col.tolist())

    summary = {"n_cells": int(len(cells)), "crashes": int(cells.crashes.sum())}
    i_all, p_all, ei = morans_i(cells.crashes, nb)
    i_ksi, p_ksi, _ = morans_i(cells.ksi_crashes, nb)
    summary["morans_i"] = {"crashes": {"I": i_all, "p_perm": p_all, "expected_I": ei},
                           "ksi": {"I": i_ksi, "p_perm": p_ksi, "expected_I": ei}}
    for col, tag in (("crashes", "gi"), ("ksi_crashes", "gi_ksi")):
        z = getis_ord_gi_star(cells[col].to_numpy(), nb)
        p = 2 * stats.norm.sf(np.abs(z))
        cells[f"{tag}_z"], cells[f"{tag}_p_fdr"] = z, bh_fdr(p)
        cells[f"{tag}_class"] = classify(z, cells[f"{tag}_p_fdr"].to_numpy())
        summary[f"{tag}_classes"] = cells[f"{tag}_class"].value_counts().to_dict()
    # emerging hotspot trends
    yearly = cells[[f"y{y}" for y in YEARS]].to_numpy()
    mk = [mann_kendall(row) for row in yearly]
    cells["trend_tau"], cells["trend_p"] = [m[0] for m in mk], [m[1] for m in mk]
    hot = cells.gi_class.str.startswith("hot spot")

    def trend_label(row):
        if not row.gi_class.startswith("hot spot"):
            return ""
        if row.trend_p < 0.05 and row.trend_tau > 0:
            return "intensifying"
        if row.trend_p < 0.05 and row.trend_tau < 0:
            return "diminishing"
        return "persistent"
    cells["hotspot_trend"] = cells.apply(trend_label, axis=1)
    summary["hotspot_trends"] = cells.loc[hot, "hotspot_trend"].value_counts().to_dict()
    top = cells.sort_values("crashes", ascending=False)
    summary["concentration"] = {
        f"top{k}pct_cells_share": float(top.crashes.head(max(1, int(len(top) * k / 100))).sum() / top.crashes.sum())
        for k in (1, 5, 10, 20)}
    summary["hot_cells_share_of_crashes"] = float(cells.loc[hot, "crashes"].sum() / cells.crashes.sum())
    summary["hot_cells_share_of_ksi"] = float(cells.loc[hot, "ksi_crashes"].sum() / cells.ksi_crashes.sum())
    summary["hot_cells_area_share"] = float(hot.mean())
    cells.to_csv(os.path.join(out, "cells.csv"), index=False)
    top[["cell_id", "lat", "lng", "top_street", "crashes", "injury_crashes", "ksi_crashes", "fatalities", "gi_z",
         "gi_class", "hotspot_trend"]].head(25).to_csv(os.path.join(out, "top25_cells.csv"), index=False)

    # binned Gaussian KDE: histogram on a 0.002 deg (~200 m) lattice smoothed with a Gaussian kernel of
    # bandwidth h = 400 m (identical to a point KDE evaluated on the lattice, up to binning error)
    ni = int(round((KDE_LAT[1] - KDE_LAT[0]) / KDE_STEP)) + 1
    nj = int(round((KDE_LNG[1] - KDE_LNG[0]) / KDE_STEP)) + 1
    hist = np.zeros((ni, nj))
    ok = (fine.i >= 0) & (fine.i < ni) & (fine.j >= 0) & (fine.j < nj)
    hist[fine.i[ok].astype(int), fine.j[ok].astype(int)] = fine["count"][ok]
    h_m = 400.0
    sig_i, sig_j = h_m / (KDE_STEP * 111_000), h_m / (KDE_STEP * 111_000 * np.cos(np.radians(41.85)))
    dens = gaussian_filter(hist, sigma=(sig_i, sig_j), mode="constant")
    dens /= dens.sum() * (KDE_STEP * 111.0) * (KDE_STEP * 111.0 * np.cos(np.radians(41.85)))   # per km^2
    gy, gx = np.meshgrid(KDE_LAT[0] + (np.arange(ni) + 0.5) * KDE_STEP,
                         KDE_LNG[0] + (np.arange(nj) + 0.5) * KDE_STEP, indexing="ij")
    np.savez_compressed(os.path.join(out, "kde.npz"), gx=gx, gy=gy, density=dens)
    summary["kde"] = {"lattice_deg": KDE_STEP, "bandwidth_m": h_m, "points": int(hist.sum())}
    with open(os.path.join(out, "summary.json"), "w") as f:
        json.dump(summary, f, indent=2)
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
