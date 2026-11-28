"""Fast checks for metrics, spatial statistics, MapReduce and the Spark cleaning/fusion stage.

    pytest -q                 # everything (the Spark end-to-end test takes ~1-2 min)
    pytest -q -m "not spark"  # pure-python tests only
"""
import json
import os
import subprocess
import sys

import numpy as np
import pandas as pd
import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT, "src"))
sys.path.insert(0, os.path.join(ROOT, "scripts"))
from config import CELL_DLAT, CELL_DLNG, LAT_MIN, LNG_MIN, cell_center, cell_of  # noqa: E402
from eda import parse_blocks  # noqa: E402
from hotspots import bh_fdr, getis_ord_gi_star, mann_kendall, morans_i, queen_neighbours  # noqa: E402
from metrics import best_f1_threshold, binary_metrics, count_metrics, hotspot_hit_rate, poisson_deviance  # noqa: E402


# ------------------------------------------------------------------ metrics
def test_best_threshold_and_binary_metrics():
    y = np.array([0, 0, 0, 1, 1, 1])
    p = np.array([0.1, 0.2, 0.3, 0.7, 0.8, 0.9])
    thr = best_f1_threshold(y, p)
    m = binary_metrics(y, p, thr)
    assert 0.3 < thr <= 0.7
    assert m["roc_auc"] == 1.0 and m["f1"] == 1.0 and m["balanced_accuracy"] == 1.0


def test_poisson_deviance_and_count_metrics():
    y = np.array([0, 1, 2, 0, 3])
    assert poisson_deviance(y, y + 1e-12) < 1e-6
    m = count_metrics(y, np.full(5, y.mean()))
    assert abs(m["deviance_explained"]) < 1e-9
    assert count_metrics(y, y + 1e-9)["deviance_explained"] > 0.99


def test_hotspot_hit_rate_pai():
    # 10 cells x 2 days, all crashes in cell 0 -> flagging top 10% (1 cell) captures everything
    df = pd.DataFrame({"day": np.repeat([1, 2], 10), "cell": np.tile(range(10), 2)})
    df["y"] = (df.cell == 0).astype(int) * 3
    df["score"] = -df.cell
    r = hotspot_hit_rate(df, "score", k_fracs=(0.1,))
    assert r["top10pct"]["hit_rate"] == 1.0 and abs(r["top10pct"]["pai"] - 10) < 1e-9


# ------------------------------------------------------------------ spatial statistics
def grid(n=15):
    rows, cols = np.meshgrid(range(n), range(n), indexing="ij")
    return rows.ravel(), cols.ravel()


def test_gi_star_finds_injected_cluster():
    r, c = grid()
    x = np.random.default_rng(0).poisson(5, len(r)).astype(float)
    hot = (abs(r - 7) <= 1) & (abs(c - 7) <= 1)
    x[hot] += 40
    nb = queen_neighbours(r.tolist(), c.tolist())
    z = getis_ord_gi_star(x, nb)
    centre = int(np.where((r == 7) & (c == 7))[0][0])
    assert z[centre] > 5 and np.argmax(z) == centre
    assert np.median(np.abs(z[~hot])) < 2


def test_morans_i_sign():
    r, c = grid(12)
    nb = queen_neighbours(r.tolist(), c.tolist())
    smooth = r.astype(float)                          # strong spatial gradient -> positive autocorrelation
    checker = ((r + c) % 2).astype(float)             # rook checkerboard -> negative-ish in queen weights
    i_s, p_s, _ = morans_i(smooth, nb, perms=49)
    i_c, _, _ = morans_i(checker, nb, perms=49)
    assert i_s > 0.5 and p_s < 0.05 and i_c < i_s


def test_bh_fdr_and_mann_kendall():
    p = np.array([0.001, 0.01, 0.03, 0.5, 0.9])
    adj = bh_fdr(p)
    assert np.all(adj >= p) and np.all(np.diff(adj[np.argsort(p)]) >= -1e-12)
    tau, pv = mann_kendall([1, 2, 3, 4, 5, 6, 7])
    assert tau == 1.0 and pv < 0.01


def test_grid_roundtrip():
    lat, lng = 41.8781, -87.6298
    r, c = cell_of(lat, lng)
    clat, clng = cell_center(r, c)
    assert abs(clat - lat) <= CELL_DLAT / 2 and abs(clng - lng) <= CELL_DLNG / 2
    assert r == int((lat - LAT_MIN) // CELL_DLAT) and c == int((lng - LNG_MIN) // CELL_DLNG)


# ------------------------------------------------------------------ MapReduce mapper / reducer
def test_mapreduce_mapper_reducer(tmp_path):
    from download_data import CRASH_COLS
    rows = []
    for i, (lat, lng, inj, t) in enumerate([(41.8781, -87.6298, 1, "2020-05-01T10:00:00.000"),
                                            (41.8782, -87.6297, 0, "2021-05-01T10:00:00.000"),
                                            (0.0, 0.0, 1, "2021-05-01T10:00:00.000"),          # bad geocode
                                            (41.95, -87.70, 0, "2018-05-01T10:00:00.000")]):  # outside window
        r = {c: "" for c in CRASH_COLS}
        r.update(crash_record_id=f"id{i}", crash_date=t, latitude=lat, longitude=lng, injuries_total=inj,
                 injuries_fatal=0, injuries_incapacitating=inj)
        rows.append(r)
    csv = tmp_path / "c.csv"
    pd.DataFrame(rows)[CRASH_COLS].to_csv(csv, index=False)
    mr = os.path.join(ROOT, "src", "mapreduce")
    out = subprocess.run(f"cat {csv} | python3 {mr}/hotspot_mapper.py | sort | python3 {mr}/hotspot_reducer.py",
                         shell=True, capture_output=True, text=True, check=True).stdout.strip().split("\n")
    r, c = cell_of(41.8781, -87.6298)
    assert out == [f"{r}_{c}\t2\t1\t1"]


def test_hive_query_blocks_parse():
    blocks = parse_blocks(os.path.join(ROOT, "hive", "queries.sql"))
    assert {"yearly_summary", "hour_by_dow", "weather_exposure_rate", "congestion_decile_rate"} <= set(blocks)
    assert all(b.upper().lstrip().startswith(("SELECT", "WITH")) for b in blocks.values())


# ------------------------------------------------------------------ Spark end-to-end on tiny synthetic data
@pytest.mark.spark
def test_spark_ingest_clean_fuse(tmp_path):
    data = tmp_path / "data"
    env = dict(os.environ, UARA_DATA=str(data), UARA_RESULTS=str(tmp_path / "results"), UARA_CORES="2",
               UARA_DRIVER_MEM="2g", UARA_SHUFFLE="4")
    subprocess.run([sys.executable, os.path.join(ROOT, "scripts", "make_synthetic.py"), "--out", str(data / "raw"),
                    "--start", "2023-12-25", "--end", "2024-01-10 23:00", "--rate", "2"], check=True, env=env)
    for stage in ("ingest.py", "clean_fuse.py"):
        subprocess.run([sys.executable, os.path.join(ROOT, "src", stage)], check=True, env=env,
                       capture_output=True)
    stats = json.load(open(tmp_path / "results" / "cleaning_stats.json"))
    assert stats["rows"] == stats["raw_rows"] > 500
    assert stats["with_weather"] == stats["rows"]                # every crash hour has weather
    assert stats["with_region"] == stats["geo_valid"]            # quadrants cover the whole box
    assert stats["with_congestion"] >= 0.95 * stats["rows"]      # previous-hour speed fused
    assert 0.05 < stats["injury_rate"] < 0.6
