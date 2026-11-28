"""Replay REAL held-out events as a live stream (Kafka topics or a JSON-lines file drop).

    python streaming/producer.py --sink kafka --speedup 3600     # 1 h of data per second
    python streaming/producer.py --sink files --out data/stream_in --speedup 0   # as fast as possible

Topics / sub-directories
  traffic_speed : CTA bus-GPS speed estimate per region every 10 minutes (Traffic Tracker, raw)
  crash_reports : police crash reports as they occur (Chicago crashes; outcome fields removed)
The default window is the week 2025-06-02 .. 2025-06-08, which lies in the TEST year, so no model
has seen these events.  --crash-year 2025 instead replays all 2025 crash reports (load test).
"""
import argparse
import json
import os
import sys
import time

import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from config import LAKE, RAW, spark_session  # noqa: E402

CRASH_FIELDS = ["crash_id", "lat", "lng", "speed_limit", "weather_condition", "lighting_condition",
                "roadway_surface_cond", "traffic_control_device", "device_condition", "trafficway_type", "alignment",
                "road_defect", "first_crash_type", "prim_contributory_cause", "hit_and_run", "num_units",
                "intersection_related", "work_zone"]


def to_json(rec):
    """numpy scalars -> native Python (json would otherwise stringify them and Spark's from_json reads NULL)."""
    return json.dumps(rec, default=lambda o: o.item() if hasattr(o, "item") else str(o))


def load_events(start, end, crash_year=None):
    # read the silver Parquet directly: the embedded (Derby) Hive metastore admits one JVM at a time and the
    # streaming consumer already holds it
    spark = spark_session("UARA-producer-load", hive=False, cores="2", memory="2g")
    q = spark.read.parquet(os.path.join(LAKE, "silver", "crashes_clean"))
    if crash_year:
        q = q.where(f"year = {crash_year}")
    else:
        q = q.where(f"crash_ts >= timestamp'{start}' AND crash_ts < timestamp'{end}'")
    crashes = q.selectExpr("crash_ts", *CRASH_FIELDS).toPandas()
    spark.stop()
    crashes["topic"] = "crash_reports"
    crashes["event_time"] = crashes.pop("crash_ts").dt.strftime("%Y-%m-%dT%H:%M:%S")
    ev = [crashes]
    if not crash_year:
        sp = pd.read_csv(os.path.join(RAW, "congestion", "congestion_10min_2025-06-02_week.csv"))
        sp = sp[(sp.speed > 0) & (sp.speed < 80)].copy()
        sp["event_time"] = pd.to_datetime(sp.time).dt.strftime("%Y-%m-%dT%H:%M:%S")
        sp["topic"] = "traffic_speed"
        ev.append(sp[["event_time", "topic", "region_id", "speed", "bus_count"]])
    events = pd.concat(ev, ignore_index=True).sort_values("event_time", kind="stable")
    return events


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sink", choices=["kafka", "files"], default="kafka")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--out", default="data/stream_in")
    ap.add_argument("--start", default="2025-06-02 00:00:00")
    ap.add_argument("--end", default="2025-06-09 00:00:00")
    ap.add_argument("--crash-year", type=int, default=None)
    ap.add_argument("--speedup", type=float, default=3600.0, help="event-time seconds per wall second; 0 = max")
    ap.add_argument("--batch-minutes", type=float, default=60, help="files sink: event-time minutes per file")
    args = ap.parse_args()
    events = load_events(args.start, args.end, args.crash_year)
    print(f"replaying {len(events):,} events: {events.topic.value_counts().to_dict()}", flush=True)
    t_ev = pd.to_datetime(events.event_time)
    t0_ev, t0_wall = t_ev.iloc[0], time.time()
    if args.sink == "kafka":
        from kafka import KafkaProducer
        prod = KafkaProducer(bootstrap_servers=args.bootstrap, linger_ms=20,
                             value_serializer=lambda v: to_json(v).encode())
        for rec, te in zip(events.to_dict("records"), t_ev):
            if args.speedup > 0:
                lag = (te - t0_ev).total_seconds() / args.speedup - (time.time() - t0_wall)
                if lag > 0:
                    time.sleep(lag)
            topic = rec.pop("topic")
            rec = {k: v for k, v in rec.items() if pd.notna(v)}
            prod.send(topic, rec)
        prod.flush()
    else:
        for topic in events.topic.unique():
            os.makedirs(os.path.join(args.out, topic), exist_ok=True)
        bucket = ((t_ev - t0_ev).dt.total_seconds() // (args.batch_minutes * 60)).astype(int)
        for b, g in events.groupby(bucket):
            if args.speedup > 0:
                lag = b * args.batch_minutes * 60 / args.speedup - (time.time() - t0_wall)
                if lag > 0:
                    time.sleep(lag)
            for topic, gt in g.groupby("topic"):
                recs = [{k: v for k, v in r.items() if pd.notna(v) and k != "topic"} for r in gt.to_dict("records")]
                tmp = os.path.join(args.out, topic, f".batch_{b:06d}.json")
                with open(tmp, "w") as f:
                    f.write("\n".join(to_json(r) for r in recs))
                os.replace(tmp, os.path.join(args.out, topic, f"batch_{b:06d}.json"))   # atomic for Spark
    print(f"done in {time.time() - t0_wall:.1f}s", flush=True)


if __name__ == "__main__":
    main()
