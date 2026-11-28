"""SYNTHETIC sanity-check data with KNOWN structure, written in exactly the raw-file formats.

    python scripts/make_synthetic.py --out data/synthetic/raw
    UARA_DATA=data/synthetic UARA_RESULTS=results/synthetic_sanity python src/ingest.py   # etc.

Not used for any reported real-data result. Ground truth that the pipeline should recover:
  * 5 injected Gaussian hotspots (30 % of crashes) on top of uniform background crashes
  * crash rate x1.6 in rainy hours, x1.4 in the evening rush (16-18 h)
  * P(injury) = sigmoid(-2.2 + 1.2*darkness + 1.5*pedestrian + 0.6*(speed limit >= 35))
"""
import argparse
import csv
import os
import shutil
import sys

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))
from download_data import CRASH_COLS, WEATHER_VARS  # noqa: E402

HOTSPOTS = [(41.881, -87.630), (41.947, -87.655), (41.790, -87.700), (41.750, -87.590), (41.970, -87.760)]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="data/synthetic/raw")
    ap.add_argument("--rate", type=float, default=1.2, help="base crashes per hour")
    ap.add_argument("--start", default="2018-01-01")
    ap.add_argument("--end", default="2025-12-31 23:00")
    ap.add_argument("--seed", type=int, default=0)
    args = ap.parse_args()
    shutil.rmtree(args.out, ignore_errors=True)
    rng = np.random.default_rng(args.seed)
    hours = pd.date_range(args.start, args.end, freq="h")
    n = len(hours)
    doy = hours.dayofyear.to_numpy()
    temp = 10 - 14 * np.cos(2 * np.pi * (doy - 15) / 365) + rng.normal(0, 3, n)
    rain = rng.random(n) < 0.10
    precip = np.where(rain, rng.gamma(1.2, 1.5, n), 0.0)
    snow = np.where(rain & (temp < 0), precip * 0.7, 0.0)
    os.makedirs(os.path.join(args.out, "weather"), exist_ok=True)
    wdf = pd.DataFrame({"time": hours.strftime("%Y-%m-%dT%H:%M"), "temperature_2m": temp.round(1),
                        "relative_humidity_2m": np.where(rain, 90, 60), "dew_point_2m": (temp - 5).round(1),
                        "precipitation": precip.round(2), "rain": np.where(snow > 0, 0, precip).round(2),
                        "snowfall": snow.round(2), "snow_depth": 0.0, "cloud_cover": np.where(rain, 95, 30),
                        "wind_speed_10m": rng.gamma(4, 4, n).round(1), "wind_gusts_10m": rng.gamma(6, 5, n).round(1),
                        "weather_code": np.where(snow > 0, 71, np.where(rain, 61, 1)),
                        "is_day": ((hours.hour >= 6) & (hours.hour < 19)).astype(int)})
    for y, g in wdf.groupby(hours.year):
        g[["time"] + WEATHER_VARS].to_csv(os.path.join(args.out, "weather", f"weather_hourly_{y}.csv"), index=False)

    # four congestion regions = quadrants of the city box
    os.makedirs(os.path.join(args.out, "congestion"), exist_ok=True)
    boxes = [(1, -87.95, -87.735, 41.835, 42.03), (2, -87.735, -87.52, 41.835, 42.03),
             (3, -87.95, -87.735, 41.64, 41.835), (4, -87.735, -87.52, 41.64, 41.835)]
    with open(os.path.join(args.out, "congestion", "regions.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["region_id", "region", "west", "east", "south", "north"])
        for rid, we, ea, so, no in boxes:
            w.writerow([rid, f"Synthetic {rid}", we, ea, so, no])
    rush = np.isin(hours.hour, [7, 8, 16, 17, 18])
    for rid, *_ in boxes:
        sp = 26 - 7 * rush - 3 * rain + rng.normal(0, 1.5, n)
        df = pd.DataFrame({"region_id": rid, "day": hours.strftime("%Y-%m-%dT00:00:00.000"), "hour": hours.hour,
                           "mean_speed": sp.round(2), "buses": 120, "reads": 2000, "n_estimates": 6})
        for ym, g in df.groupby(hours.strftime("%Y-%m")):
            path = os.path.join(args.out, "congestion", f"congestion_hourly_{ym}.csv")
            g.to_csv(path, mode="a", header=not os.path.exists(path), index=False)

    # crashes
    lam = args.rate * np.where(rain, 1.6, 1.0) * np.where(np.isin(hours.hour, [16, 17, 18]), 1.4, 1.0) * \
        np.where(np.isin(hours.hour, [1, 2, 3, 4]), 0.4, 1.0)
    k = rng.poisson(lam)
    idx = np.repeat(np.arange(n), k)
    m = len(idx)
    ts = hours[idx] + pd.to_timedelta(rng.integers(0, 3600, m), unit="s")
    is_hot = rng.random(m) < 0.30
    h = rng.integers(0, len(HOTSPOTS), m)
    lat = np.where(is_hot, np.array(HOTSPOTS)[h, 0] + rng.normal(0, 0.004, m), rng.uniform(41.66, 42.01, m))
    lng = np.where(is_hot, np.array(HOTSPOTS)[h, 1] + rng.normal(0, 0.004, m), rng.uniform(-87.92, -87.55, m))
    dark = ~((ts.hour >= 6) & (ts.hour < 19))
    ped = rng.random(m) < 0.06
    speed = rng.choice([25, 30, 35, 40], m, p=[0.3, 0.45, 0.15, 0.10])
    logit = -2.2 + 1.2 * dark + 1.5 * ped + 0.6 * (speed >= 35)
    injured = rng.random(m) < 1 / (1 + np.exp(-logit))
    ksi = injured & (rng.random(m) < 0.08)
    wet = rain[idx]
    rows = pd.DataFrame({c: "" for c in CRASH_COLS}, index=range(m))
    rows["crash_record_id"] = [f"syn{i:08d}" for i in range(m)]
    rows["crash_date"] = ts.strftime("%Y-%m-%dT%H:%M:%S.000")
    rows["posted_speed_limit"] = speed
    rows["traffic_control_device"] = rng.choice(["NO CONTROLS", "TRAFFIC SIGNAL", "STOP SIGN/FLASHER"], m)
    rows["device_condition"] = "FUNCTIONING PROPERLY"
    rows["weather_condition"] = np.where(wet, "RAIN", "CLEAR")
    rows["lighting_condition"] = np.where(dark, "DARKNESS, LIGHTED ROAD", "DAYLIGHT")
    rows["first_crash_type"] = np.where(ped, "PEDESTRIAN", rng.choice(["REAR END", "TURNING", "PARKED MOTOR VEHICLE"], m))
    rows["trafficway_type"] = rng.choice(["NOT DIVIDED", "DIVIDED - W/MEDIAN (NOT RAISED)", "ONE-WAY"], m)
    rows["alignment"] = "STRAIGHT AND LEVEL"
    rows["roadway_surface_cond"] = np.where(wet, "WET", "DRY")
    rows["road_defect"] = "NO DEFECTS"
    rows["prim_contributory_cause"] = rng.choice(["UNABLE TO DETERMINE", "FAILING TO YIELD RIGHT-OF-WAY",
                                                 "FOLLOWING TOO CLOSELY"], m)
    rows["street_name"] = rng.choice(["SYNTH AVE", "MODEL ST", "SPARK BLVD"], m)
    rows["num_units"] = 2
    rows["injuries_total"] = injured.astype(int)
    rows["injuries_fatal"] = 0
    rows["injuries_incapacitating"] = ksi.astype(int)
    rows["injuries_non_incapacitating"] = (injured & ~ksi).astype(int)
    rows["latitude"], rows["longitude"] = lat.round(6), lng.round(6)
    os.makedirs(os.path.join(args.out, "crashes"), exist_ok=True)
    for ym, g in rows.groupby(ts.strftime("%Y-%m")):
        g[CRASH_COLS].to_csv(os.path.join(args.out, "crashes", f"crashes_{ym}.csv"), index=False)
    print(f"synthetic: {m:,} crashes, {n:,} weather hours, {len(boxes)} regions -> {args.out}")


if __name__ == "__main__":
    main()
