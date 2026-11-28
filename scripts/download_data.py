"""Download the three REAL data sources into data/raw/ (resumable, chunked, verified).

  1. Chicago Traffic Crashes - Crashes (City of Chicago open data, Socrata id 85ca-t3if)
     one CSV per month, row count checked against the server-side count
  2. Chicago Traffic Tracker - Historical Congestion Estimates by Region 2018-2026 (kf7e-cur8)
     CTA bus-GPS speeds for 29 regions every 10 min, aggregated server-side to region x hour,
     plus the 29 region bounding boxes and one week of raw 10-minute readings for the stream replay
  3. Open-Meteo historical weather (ERA5 reanalysis), hourly, Chicago Loop, one CSV per year

    python scripts/download_data.py                    # 2018-01 .. 2025-12 (default)
    python scripts/download_data.py --start 2024-01 --end 2024-03   # small trial run

Every chunk is written to <name>.part and renamed only when complete, so an interrupted run can
simply be restarted: finished chunks are skipped.
"""
import argparse
import calendar
import csv
import io
import json
import os
import sys
import time
from datetime import date

import requests

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from config import CITY_LAT, CITY_LNG, RAW  # noqa: E402

SODA = "https://data.cityofchicago.org/resource"
CRASH_ID, CONG_ID = "85ca-t3if", "kf7e-cur8"
CRASH_COLS = ["crash_record_id", "crash_date", "crash_date_est_i", "posted_speed_limit",
              "traffic_control_device", "device_condition", "weather_condition", "lighting_condition",
              "first_crash_type", "trafficway_type", "lane_cnt", "alignment", "roadway_surface_cond",
              "road_defect", "report_type", "crash_type", "intersection_related_i", "hit_and_run_i",
              "damage", "prim_contributory_cause", "sec_contributory_cause", "street_name", "beat_of_occurrence",
              "work_zone_i", "num_units", "most_severe_injury", "injuries_total", "injuries_fatal",
              "injuries_incapacitating", "injuries_non_incapacitating", "crash_hour", "crash_day_of_week",
              "crash_month", "latitude", "longitude"]
WEATHER_VARS = ["temperature_2m", "relative_humidity_2m", "dew_point_2m", "precipitation", "rain", "snowfall",
                "snow_depth", "cloud_cover", "wind_speed_10m", "wind_gusts_10m", "weather_code", "is_day"]
SESSION = requests.Session()
SESSION.headers["User-Agent"] = "urban-accident-risk-analytics/1.0 (research download script)"


def get(url, params, tries=6, timeout=300):
    for i in range(tries):
        try:
            r = SESSION.get(url, params=params, timeout=timeout)
            if r.status_code == 200:
                return r
            if r.status_code in (400, 404):
                raise RuntimeError(f"HTTP {r.status_code}: {r.text[:300]}")
            print(f"   HTTP {r.status_code}: {r.text[:200]}")
        except requests.RequestException as e:
            print(f"   network error: {e}")
        wait = min(120, 5 * 2 ** i)
        print(f"   retry {i + 1}/{tries} in {wait}s")
        time.sleep(wait)
    raise RuntimeError(f"giving up on {url} {params}")


def atomic_write(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path + ".part", "w", encoding="utf-8", newline="") as f:
        f.write(text)
    os.replace(path + ".part", path)


def months(start, end):
    y, m = map(int, start.split("-"))
    ey, em = map(int, end.split("-"))
    while (y, m) <= (ey, em):
        nxt = (y + (m == 12), m % 12 + 1)
        yield f"{y:04d}-{m:02d}", f"{y:04d}-{m:02d}-01T00:00:00", f"{nxt[0]:04d}-{nxt[1]:02d}-01T00:00:00"
        y, m = nxt


def n_rows(text):
    return max(0, sum(1 for _ in csv.reader(io.StringIO(text))) - 1)


def crashes(start, end):
    out = os.path.join(RAW, "crashes")
    for tag, a, b in months(start, end):
        path = os.path.join(out, f"crashes_{tag}.csv")
        if os.path.exists(path):
            continue
        where = f"crash_date >= '{a}' AND crash_date < '{b}'"
        expected = int(get(f"{SODA}/{CRASH_ID}.json",
                           {"$select": "count(crash_record_id) as n", "$where": where}).json()[0]["n"])
        r = get(f"{SODA}/{CRASH_ID}.csv", {"$select": ",".join(CRASH_COLS), "$where": where,
                                           "$limit": 200000})
        got = n_rows(r.text)
        if got != expected:
            raise RuntimeError(f"crashes {tag}: got {got} rows, server says {expected}")
        atomic_write(path, r.text)
        print(f"crashes {tag}: {got:,} rows")


def congestion(start, end):
    out = os.path.join(RAW, "congestion")
    reg = os.path.join(out, "regions.csv")
    if not os.path.exists(reg):
        r = get(f"{SODA}/{CONG_ID}.csv", {"$select": "region_id,region,west,east,south,north,count(*) as n",
                                          "$group": "region_id,region,west,east,south,north",
                                          "$where": "time >= '2024-01-01T00:00:00' AND time < '2024-01-02T00:00:00'",
                                          "$order": "n DESC", "$limit": 5000})
        # keep the most frequent box per region (boxes are static; guard against rare edits)
        rows, seen = list(csv.DictReader(io.StringIO(r.text))), set()
        buf = io.StringIO()
        w = csv.DictWriter(buf, ["region_id", "region", "west", "east", "south", "north"])
        w.writeheader()
        for row in rows:
            if row["region_id"] not in seen:
                seen.add(row["region_id"])
                w.writerow({k: row[k] for k in w.fieldnames})
        atomic_write(reg, buf.getvalue())
        print(f"congestion regions: {len(seen)}")
    for tag, a, b in months(start, end):
        path = os.path.join(out, f"congestion_hourly_{tag}.csv")
        if os.path.exists(path) or tag < "2018-03":
            continue
        r = get(f"{SODA}/{CONG_ID}.csv", {
            "$select": "region_id, date_trunc_ymd(time) as day, hour, avg(speed) as mean_speed, "
                       "sum(bus_count) as buses, sum(num_reads) as reads, count(*) as n_estimates",
            "$where": f"time >= '{a}' AND time < '{b}' AND speed > 0",
            "$group": "region_id, day, hour", "$order": "day, hour, region_id", "$limit": 100000})
        atomic_write(path, r.text)
        print(f"congestion {tag}: {n_rows(r.text):,} region-hours")


def congestion_stream_week(a="2025-06-02T00:00:00", b="2025-06-09T00:00:00"):
    path = os.path.join(RAW, "congestion", "congestion_10min_2025-06-02_week.csv")
    if os.path.exists(path):
        return
    r = get(f"{SODA}/{CONG_ID}.csv", {"$select": "time,region_id,speed,bus_count,num_reads",
                                      "$where": f"time >= '{a}' AND time < '{b}'",
                                      "$order": "time, region_id", "$limit": 100000})
    atomic_write(path, r.text)
    print(f"congestion raw 10-min week: {n_rows(r.text):,} readings")


def weather(start, end):
    out = os.path.join(RAW, "weather")
    for y in range(int(start[:4]), int(end[:4]) + 1):
        path = os.path.join(out, f"weather_hourly_{y}.csv")
        if os.path.exists(path):
            continue
        last = date(y, 12, 31)
        if y == int(end[:4]):
            ey, em = map(int, end.split("-"))
            last = date(ey, em, calendar.monthrange(ey, em)[1])
        r = get("https://archive-api.open-meteo.com/v1/archive", {
            "latitude": CITY_LAT, "longitude": CITY_LNG, "start_date": f"{y}-01-01", "end_date": last.isoformat(),
            "hourly": ",".join(WEATHER_VARS), "timezone": "America/Chicago"})
        h = r.json()["hourly"]
        buf = io.StringIO()
        w = csv.writer(buf)
        w.writerow(["time"] + WEATHER_VARS)
        for i, t in enumerate(h["time"]):
            w.writerow([t] + [h[v][i] for v in WEATHER_VARS])
        atomic_write(path, buf.getvalue())
        print(f"weather {y}: {len(h['time']):,} hours")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default="2018-01")
    ap.add_argument("--end", default="2025-12")
    ap.add_argument("--only", choices=["crashes", "congestion", "weather"], default=None)
    args = ap.parse_args()
    t0 = time.time()
    if args.only in (None, "weather"):
        weather(args.start, args.end)
    if args.only in (None, "congestion"):
        congestion(args.start, args.end)
        congestion_stream_week()
    if args.only in (None, "crashes"):
        crashes(args.start, args.end)
    manifest = {}
    for root, _, files in os.walk(RAW):
        for f in files:
            if f.endswith(".csv"):
                p = os.path.join(root, f)
                manifest[os.path.relpath(p, RAW)] = os.path.getsize(p)
    with open(os.path.join(RAW, "manifest.json"), "w") as f:
        json.dump({"files": len(manifest), "bytes": sum(manifest.values()), "sizes": manifest}, f, indent=1)
    print(f"done in {time.time() - t0:.0f}s: {len(manifest)} files, {sum(manifest.values()) / 1e6:.1f} MB")


if __name__ == "__main__":
    main()
