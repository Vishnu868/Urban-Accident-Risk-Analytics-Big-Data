#!/usr/bin/env python3
"""Hadoop-streaming mapper: raw crash CSV lines -> "cell_id <TAB> 1 <TAB> injury <TAB> ksi".

Applies the same veracity rules as the Spark cleaning job (study window, Chicago bounding box,
~1 km grid). Stand-alone on purpose (no project imports) so Hadoop can ship it with -files.
"""
import csv
import sys

COLS = ["crash_record_id", "crash_date", "crash_date_est_i", "posted_speed_limit", "traffic_control_device",
        "device_condition", "weather_condition", "lighting_condition", "first_crash_type", "trafficway_type",
        "lane_cnt", "alignment", "roadway_surface_cond", "road_defect", "report_type", "crash_type",
        "intersection_related_i", "hit_and_run_i", "damage", "prim_contributory_cause", "sec_contributory_cause",
        "street_name", "beat_of_occurrence", "work_zone_i", "num_units", "most_severe_injury", "injuries_total",
        "injuries_fatal", "injuries_incapacitating", "injuries_non_incapacitating", "crash_hour",
        "crash_day_of_week", "crash_month", "latitude", "longitude"]
IX = {c: i for i, c in enumerate(COLS)}
LAT_MIN, LAT_MAX, LNG_MIN, LNG_MAX = 41.64, 42.03, -87.95, -87.52
DLAT, DLNG = 0.009, 0.012
START, END = "2019-01-01", "2025-12-31T23:59:59.999"


def fnum(s):
    try:
        return float(s)
    except ValueError:
        return None


def main():
    for row in csv.reader(sys.stdin):
        if len(row) != len(COLS) or row[0] == "crash_record_id":
            continue
        t = row[IX["crash_date"]]
        if not (START <= t <= END):
            continue
        lat, lng = fnum(row[IX["latitude"]]), fnum(row[IX["longitude"]])
        if lat is None or lng is None or not (LAT_MIN <= lat <= LAT_MAX and LNG_MIN <= lng <= LNG_MAX):
            continue
        cell = f"{int((lat - LAT_MIN) // DLAT)}_{int((lng - LNG_MIN) // DLNG)}"
        inj, fat, inc = (fnum(row[IX[c]]) or 0 for c in ("injuries_total", "injuries_fatal", "injuries_incapacitating"))
        sys.stdout.write(f"{cell}\t1\t{int(inj > 0)}\t{int(fat + inc > 0)}\n")


if __name__ == "__main__":
    main()
