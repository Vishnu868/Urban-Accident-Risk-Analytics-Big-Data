"""End-to-end speed-layer run: replay a real test week through Kafka, score it, and evaluate.

    bash scripts/kafka.sh start
    python streaming/run_demo.py --source kafka --speedup 3600     # 1 event-hour per second
    python streaming/run_demo.py --source files                     # no Kafka needed

Writes results/streaming/{summary.json, zone_alerts.csv, triage_sample.csv}:
  * throughput and micro-batch durations (StreamingQueryProgress)
  * end-to-end latency = scoring time - Kafka ingestion timestamp, per crash report
  * agreement of the streamed P(injury) with the batch-layer score of the same records
  * accuracy of the streamed next-hour region forecasts against the observed counts
"""
import argparse
import json
import os
import shutil
import subprocess
import sys
import time

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "src"))
from config import DATA, MODELS, RESULTS, spark_session  # noqa: E402
from metrics import count_metrics  # noqa: E402


def reset_topics():
    k = os.path.join(HERE, "..", "tools", "kafka", "bin", "kafka-topics.sh")
    for t in ("crash_reports", "traffic_speed"):
        subprocess.run([k, "--bootstrap-server", "localhost:9092", "--delete", "--topic", t], capture_output=True)
    time.sleep(3)
    for t in ("crash_reports", "traffic_speed"):
        subprocess.run([k, "--bootstrap-server", "localhost:9092", "--create", "--if-not-exists", "--topic", t,
                        "--partitions", "3", "--replication-factor", "1"], capture_output=True, check=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=["kafka", "files"], default="kafka")
    ap.add_argument("--speedup", type=float, default=3600)
    ap.add_argument("--timeout", type=int, default=900)
    ap.add_argument("--eval-only", action="store_true", help="evaluate the last run's outputs without replaying")
    args = ap.parse_args()
    out = os.path.join(DATA, "stream_out")
    inp = os.path.join(DATA, "stream_in")
    produce_s = float("nan")
    if not args.eval_only:
        produce_s = replay(args, out, inp)
    evaluate(args, out, produce_s)


def replay(args, out, inp):
    shutil.rmtree(out, ignore_errors=True)
    shutil.rmtree(inp, ignore_errors=True)
    if args.source == "kafka":
        reset_topics()
    env = dict(os.environ, UARA_DRIVER_MEM=os.environ.get("UARA_DRIVER_MEM", "4g"))
    log = open(os.path.join(DATA, "stream_consumer.log"), "w")
    cons = subprocess.Popen([sys.executable, os.path.join(HERE, "realtime_risk.py"), "--source", args.source,
                             "--out", out, "--input", inp, "--timeout", str(args.timeout)], stdout=log,
                            stderr=subprocess.STDOUT, env=env)
    time.sleep(40 if args.source == "kafka" else 5)      # let the queries start (Kafka package resolution)
    t0 = time.time()
    try:
        subprocess.run([sys.executable, os.path.join(HERE, "producer.py"), "--sink", args.source, "--out", inp,
                        "--speedup", str(args.speedup)], check=True, env=env)
        produce_s = time.time() - t0
        cons.wait(timeout=args.timeout + 120)
    finally:
        if cons.poll() is None:          # never leave an orphaned consumer holding the Hive metastore
            cons.terminate()
            cons.wait(timeout=60)
    if cons.returncode != 0:
        raise RuntimeError(open(os.path.join(DATA, "stream_consumer.log")).read()[-4000:])
    with open(os.path.join(out, "producer_seconds.txt"), "w") as f:
        f.write(str(produce_s))
    return produce_s


def evaluate(args, out, produce_s):
    if produce_s != produce_s and os.path.exists(os.path.join(out, "producer_seconds.txt")):
        produce_s = float(open(os.path.join(out, "producer_seconds.txt")).read())

    spark = spark_session("UARA-stream-eval")
    tri = spark.read.parquet(os.path.join(out, "triage")).toPandas()
    import glob
    zones = pd.concat([pd.read_parquet(f) for f in sorted(glob.glob(os.path.join(out, "zones", "*.parquet")))],
                      ignore_index=True)
    # batch-layer scores of the same crash records, for an exactness check
    from pyspark.ml import PipelineModel
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql import functions as F
    sys.path.insert(0, os.path.join(HERE, "..", "src"))
    from severity_model import load
    ids = spark.createDataFrame(tri[["crash_id"]].drop_duplicates())
    batch = (PipelineModel.load(os.path.join(MODELS, "severity_gbt_full"))
             .transform(load(spark, "injury").join(ids, "crash_id"))
             .select("crash_id", "label", vector_to_array("probability")[1].alias("p_batch")).toPandas())
    panel = spark.table("urban_mobility.region_hour_panel").where(
        "hour_ts >= timestamp'2025-06-02 00:00:00' AND hour_ts < timestamp'2025-06-09 00:00:00'"
    ).select("region_id", "hour_ts", "y", "hist_rate_how").toPandas()
    spark.stop()

    tri = tri.drop_duplicates("crash_id")
    j = tri.merge(batch, on="crash_id", how="inner")
    lat = (pd.to_datetime(tri.scored_ts) - pd.to_datetime(tri.ingest_ts)).dt.total_seconds()
    zones = zones.sort_values("batch_id").drop_duplicates(["region_id", "hour_ts"], keep="last")
    zf = zones.dropna(subset=["expected_crashes"]).merge(panel, on=["region_id", "hour_ts"], how="inner")
    prog = json.load(open(os.path.join(out, "progress.json")))
    pr = pd.DataFrame(prog)
    summary = {
        "source": args.source, "replay_window": "2025-06-02 .. 2025-06-08 (test year)",
        "speedup": args.speedup, "producer_seconds": round(produce_s, 1),
        "crash_reports_scored": int(len(tri)), "priority_flagged": int(tri.priority.sum()),
        "region_windows": int(len(zones)), "anomaly_alerts": int(zones.anomaly.sum()),
        "high_risk_next_hour": int((zones.risk_level_next_hour == "HIGH").sum()),
        "latency_s": {"p50": float(np.median(lat)), "p95": float(np.percentile(lat, 95)), "max": float(lat.max())},
        "batch_agreement": {"n": int(len(j)), "max_abs_diff": float((j.p_injury - j.p_batch).abs().max()),
                            "mean_abs_diff": float((j.p_injury - j.p_batch).abs().mean()),
                            "n_differ_gt_1e-6": int(((j.p_injury - j.p_batch).abs() > 1e-6).sum())},
        "triage_quality": {"injury_rate_flagged": float(j[j.priority == 1].label.mean()),
                           "injury_rate_not_flagged": float(j[j.priority == 0].label.mean()),
                           "recall": float(j[j.label == 1].priority.mean())},
        "zone_forecast_vs_observed": count_metrics(zf.y, zf.expected_crashes) if len(zf) else None,
        "zone_seasonal_baseline": count_metrics(zf.y, zf.hist_rate_how) if len(zf) else None,
        "micro_batches": {q: {"batches": int((pr["query"] == q).sum()),
                              "rows": int(pr[pr["query"] == q].numInputRows.sum()),
                              "median_duration_ms": float(pr[(pr["query"] == q) & (pr.numInputRows > 0)].durationMs.median()),
                              "max_processed_rows_per_s": float(pr[pr["query"] == q].processedRowsPerSecond.max())}
                          for q in pr["query"].unique()} if len(pr) else {},
        "progress": prog,
    }
    d = os.path.join(RESULTS, "streaming")
    os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, "summary.json"), "w") as f:
        json.dump(summary, f, indent=2, default=str)
    zones.sort_values(["hour_ts", "region_id"]).to_csv(os.path.join(d, "zone_alerts.csv"), index=False)
    j.sort_values("p_injury", ascending=False).head(200).to_csv(os.path.join(d, "triage_sample.csv"), index=False)
    print(json.dumps({k: v for k, v in summary.items() if k != "progress"}, indent=2, default=str))


if __name__ == "__main__":
    main()
