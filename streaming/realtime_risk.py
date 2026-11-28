"""Speed layer: Spark Structured Streaming risk scoring of live crash reports and bus-GPS speeds.

    python streaming/realtime_risk.py --source kafka --bootstrap localhost:9092
    python streaming/realtime_risk.py --source files --input data/stream_in

Two continuous queries run side by side:
  1. TRIAGE   crash_reports -> stream-static joins (congestion region, ERA5 weather of the hour, bus
              speed of the previous hour) -> batch-layer severity GBT (Spark MLlib PipelineModel) ->
              P(injury) per incoming report, PRIORITY flag above the validation-chosen threshold.
  2. ZONES    crash_reports + traffic_speed -> 1-hour event-time windows per region with a 30-minute
              watermark -> foreachBatch: live mean speed / crash count, next-hour expected crashes
              from the batch-layer region-hour GBT (with the live speed as its congestion input), and
              a Poisson anomaly test of the observed count against the forecast made one hour earlier.
Both sinks append to Parquet + Hive tables (urban_mobility.crash_triage_stream / zone_risk_stream);
query progress (rows/s, batch duration) is logged to results/streaming/progress.json.
"""
import argparse
import json
import os
import sys
import time

import pandas as pd
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType
from scipy.stats import poisson

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from config import DATA, MODELS, RESULTS, spark_session  # noqa: E402

KAFKA_PKG = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"
CRASH_SCHEMA = StructType([StructField("event_time", StringType()), StructField("crash_id", StringType()),
                           StructField("lat", DoubleType()), StructField("lng", DoubleType()),
                           StructField("speed_limit", DoubleType())] +
                          [StructField(c, StringType()) for c in
                           ["weather_condition", "lighting_condition", "roadway_surface_cond", "traffic_control_device",
                            "device_condition", "trafficway_type", "alignment", "road_defect", "first_crash_type",
                            "prim_contributory_cause"]] +
                          [StructField(c, DoubleType()) for c in
                           ["hit_and_run", "num_units", "intersection_related", "work_zone"]])
SPEED_SCHEMA = StructType([StructField("event_time", StringType()), StructField("region_id", DoubleType()),
                           StructField("speed", DoubleType()), StructField("bus_count", DoubleType())])
SEVERITY_THRESHOLD_FILE = os.path.join(RESULTS, "severity_injury", "metrics.json")


def read_topic(spark, args, topic, schema):
    if args.source == "kafka":
        raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", args.bootstrap)
               .option("subscribe", topic).option("startingOffsets", "earliest")
               .option("maxOffsetsPerTrigger", args.max_per_trigger).load())
        df = raw.select(F.from_json(F.col("value").cast("string"), schema).alias("e"),
                        F.col("timestamp").alias("ingest_ts")).select("e.*", "ingest_ts")
    else:
        df = (spark.readStream.schema(schema).option("maxFilesPerTrigger", args.files_per_trigger)
              .json(os.path.join(args.input, topic)).withColumn("ingest_ts", F.current_timestamp()))
    return df.withColumn("event_ts", F.to_timestamp("event_time"))


def enrich_crashes(spark, crashes):
    """Stream-static joins that reproduce the silver-layer fusion for live reports."""
    # region assignment: CASE chain ordered by region_id, so the lowest id wins where boxes overlap (3 pairs do)
    # - the same rule as clean_fuse.py, and one output row per crash (a range join would duplicate them)
    boxes = sorted(spark.table("urban_mobility.congestion_regions").collect(), key=lambda r: int(r.region_id))
    region_expr = F.lit(None).cast("int")
    for b in reversed(boxes):
        inside = ((F.col("lng") >= b.west) & (F.col("lng") < b.east) & (F.col("lat") >= b.south) & (F.col("lat") < b.north))
        region_expr = F.when(inside, F.lit(int(b.region_id))).otherwise(region_expr)
    weather = spark.table("urban_mobility.weather_hourly").select(
        "hour_ts", "temp_c", "rh", "precipitation", "precip_3h", "snowfall", "snow_depth", "wind_kmh", "is_day")
    cong = spark.table("urban_mobility.congestion_hourly").select(
        "region_id", (F.col("hour_ts") + F.expr("INTERVAL 1 HOUR")).alias("hour_ts"),
        F.col("speed").alias("speed_prev_h"))
    typ = spark.table("urban_mobility.congestion_typical")
    c = (crashes.withColumn("hour_ts", F.date_trunc("hour", "event_ts"))
         .withColumn("hour", F.hour("event_ts")).withColumn("dow", F.dayofweek("event_ts"))
         .withColumn("month", F.month("event_ts")).withColumn("is_weekend", F.col("dow").isin(1, 7).cast("int")))
    c = c.withColumn("region_id", region_expr)
    c = (c.join(F.broadcast(weather), "hour_ts", "left").join(cong, ["region_id", "hour_ts"], "left")
         .join(F.broadcast(typ), ["region_id", "dow", "hour"], "left")
         .withColumn("speed_ratio", F.col("speed_prev_h") / F.col("speed_typical"))
         .withColumn("region_str", F.coalesce(F.col("region_id").cast("string"), F.lit("none"))))
    for col in ["hour", "dow", "month", "is_weekend", "speed_limit", "temp_c", "rh", "precipitation", "precip_3h",
                "snowfall", "snow_depth", "wind_kmh", "is_day", "speed_prev_h", "speed_ratio", "lat", "lng",
                "intersection_related", "work_zone", "hit_and_run", "num_units"]:
        c = c.withColumn(col, F.col(col).cast("double"))
    c = c.withColumn("num_units", F.least(F.col("num_units"), F.lit(6.0)))     # same cap as severity_model.load
    for col in ["weather_condition", "lighting_condition", "roadway_surface_cond", "traffic_control_device",
                "trafficway_type", "alignment", "road_defect", "first_crash_type", "prim_contributory_cause"]:
        c = c.withColumn(col, F.coalesce(F.upper(F.col(col)), F.lit("UNKNOWN")))
    return c


class ZoneScorer:
    """foreachBatch handler: next-hour forecasts + Poisson anomaly alerts per region."""

    def __init__(self, spark, out_path):
        self.spark, self.out = spark, out_path
        self.model = PipelineModel.load(os.path.join(MODELS, "region_hour_gbt"))
        self.panel = spark.table("urban_mobility.region_hour_panel")
        self.forecast = {}         # (region_id, hour_ts) -> expected crashes, made one hour earlier
        self.features = self.model.stages[0].getInputCols()

    def __call__(self, batch, batch_id):
        rows = batch.select(F.col("window.start").alias("hour_ts"), "region_id", "crashes", "live_speed",
                            "speed_readings").where("region_id IS NOT NULL").toPandas()
        if rows.empty:
            return
        nxt = rows[["region_id", "hour_ts", "live_speed"]].copy()
        nxt["hour_ts"] = nxt["hour_ts"] + pd.Timedelta(hours=1)
        nxt = nxt.dropna(subset=["live_speed"])
        nxt_map = {}
        if len(nxt):
            nxt_map = self._forecast(nxt)
        self.forecast.update(nxt_map)
        self._emit(rows, nxt_map, batch_id)

    def _forecast(self, nxt):
        live = self.spark.createDataFrame(
            [(int(r.region_id), r.hour_ts.to_pydatetime(), float(r.live_speed)) for r in nxt.itertuples()],
            "region_id INT, hour_ts TIMESTAMP, live_speed DOUBLE")
        feats = (self.panel.join(F.broadcast(live), ["region_id", "hour_ts"], "inner")
                 .withColumn("speed_prev_h", F.col("live_speed"))
                 .withColumn("speed_ratio", F.col("live_speed") / F.col("speed_typical"))
                 .withColumn("speed_missing", F.lit(0)).withColumn("log_hist", F.log(F.col("hist_rate_how") + 1e-3)))
        for c in self.features:
            feats = feats.withColumn(c, F.coalesce(F.col(c).cast("double"), F.lit(0.0)))
        pred = self.model.transform(feats).select("region_id", "hour_ts", "prediction").toPandas()
        return {(int(r.region_id), r.hour_ts): max(float(r.prediction), 1e-4) for r in pred.itertuples()}

    def _emit(self, rows, nxt_map, batch_id):
        out = []
        for r in rows.itertuples():
            lam = self.forecast.get((int(r.region_id), r.hour_ts))
            p_anom = float(poisson.sf(r.crashes - 1, lam)) if lam is not None and r.crashes > 0 else (
                1.0 if lam is not None else None)
            lam_next = nxt_map.get((int(r.region_id), r.hour_ts + pd.Timedelta(hours=1)))
            level = None if lam_next is None else ("HIGH" if lam_next >= 1.0 else "MEDIUM" if lam_next >= 0.5 else "LOW")
            out.append({"batch_id": batch_id, "region_id": int(r.region_id), "hour_ts": r.hour_ts,
                        "observed_crashes": int(r.crashes), "live_speed": None if r.live_speed != r.live_speed
                        else float(r.live_speed), "speed_readings": int(r.speed_readings),
                        "expected_crashes": lam, "anomaly_p": p_anom,
                        "anomaly": bool(p_anom is not None and p_anom < 0.01),
                        "expected_next_hour": lam_next, "risk_level_next_hour": level,
                        "scored_at": time.time()})
        os.makedirs(self.out, exist_ok=True)     # Arrow writer: no schema inference on all-NULL columns
        pd.DataFrame(out).astype({"expected_crashes": "float64", "anomaly_p": "float64",
                                  "expected_next_hour": "float64", "live_speed": "float64",
                                  "risk_level_next_hour": "string"}).to_parquet(
            os.path.join(self.out, f"batch_{batch_id:06d}.parquet"), index=False)
        alerts = [o for o in out if o["anomaly"] or o["risk_level_next_hour"] == "HIGH"]
        print(f"[zones] batch {batch_id}: {len(out)} region-windows, {len(alerts)} alerts", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=["kafka", "files"], default="kafka")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--input", default=os.path.join(DATA, "stream_in"))
    ap.add_argument("--out", default=os.path.join(DATA, "stream_out"))
    ap.add_argument("--trigger", default="5 seconds")
    ap.add_argument("--max-per-trigger", type=int, default=20000)
    ap.add_argument("--files-per-trigger", type=int, default=6)
    ap.add_argument("--timeout", type=int, default=600, help="stop after N seconds")
    ap.add_argument("--idle-stop", type=int, default=45, help="stop after N seconds without new rows")
    ap.add_argument("--no-zones", action="store_true", help="triage query only (load test)")
    args = ap.parse_args()
    extra = {"spark.jars.packages": KAFKA_PKG} if args.source == "kafka" else {}
    extra["spark.sql.streaming.forceDeleteTempCheckpointLocation"] = "true"
    spark = spark_session("UARA-stream", extra=extra)
    os.makedirs(args.out, exist_ok=True)
    thr = 0.5
    if os.path.exists(SEVERITY_THRESHOLD_FILE):
        thr = json.load(open(SEVERITY_THRESHOLD_FILE))["results"]["gbt__full"]["test"]["threshold"]
    sev = PipelineModel.load(os.path.join(MODELS, "severity_gbt_full"))

    crashes = enrich_crashes(spark, read_topic(spark, args, "crash_reports", CRASH_SCHEMA))
    triage = (sev.transform(crashes)
              .select("crash_id", "event_ts", "ingest_ts", "region_id", "lat", "lng", "first_crash_type",
                      vector_to_array("probability")[1].alias("p_injury"))
              .withColumn("priority", (F.col("p_injury") >= F.lit(thr)).cast("int"))
              .withColumn("scored_ts", F.current_timestamp()))
    q1 = (triage.writeStream.format("parquet").option("path", os.path.join(args.out, "triage"))
          .option("checkpointLocation", os.path.join(args.out, "_chk_triage")).outputMode("append")
          .trigger(processingTime=args.trigger).queryName("triage").start())
    queries = [q1]
    if not args.no_zones:
        # region_id may arrive as 1.0 (JSON number) -> read as double, cast to int
        speeds = read_topic(spark, args, "traffic_speed", SPEED_SCHEMA).withColumn("region_id", F.col("region_id").cast("int"))
        ev = (crashes.select("event_ts", "region_id", F.lit(1).alias("is_crash"), F.lit(None).cast("double")
                             .alias("speed"))
              .unionByName(speeds.select("event_ts", "region_id", F.lit(0).alias("is_crash"), "speed")))
        zones = (ev.withWatermark("event_ts", "30 minutes")
                 .groupBy(F.window("event_ts", "1 hour"), "region_id")
                 .agg(F.sum("is_crash").alias("crashes"), F.avg("speed").alias("live_speed"),
                      F.count("speed").alias("speed_readings")))
        q2 = (zones.writeStream.outputMode("update").foreachBatch(ZoneScorer(spark, os.path.join(args.out, "zones")))
              .option("checkpointLocation", os.path.join(args.out, "_chk_zones"))
              .trigger(processingTime=args.trigger).queryName("zones").start())
        queries.append(q2)

    t0, last_rows, last_change, progress = time.time(), -1, time.time(), []
    while time.time() - t0 < args.timeout:
        time.sleep(5)
        rows = 0
        for q in queries:
            for p in q.recentProgress:
                key = (q.name, p["batchId"])
                if key not in {(x["query"], x["batchId"]) for x in progress}:
                    progress.append({"query": q.name, "batchId": p["batchId"], "numInputRows": p["numInputRows"],
                                     "inputRowsPerSecond": p.get("inputRowsPerSecond"),
                                     "processedRowsPerSecond": p.get("processedRowsPerSecond"),
                                     "durationMs": p.get("durationMs", {}).get("triggerExecution")})
            rows += sum(p["numInputRows"] for p in q.recentProgress)
            if q.exception():
                raise RuntimeError(q.exception())
        total = sum(x["numInputRows"] for x in progress)
        if total != last_rows:
            last_rows, last_change = total, time.time()
        elif total > 0 and time.time() - last_change > args.idle_stop:
            break
    for q in queries:
        q.stop()
    os.makedirs(os.path.join(RESULTS, "streaming"), exist_ok=True)
    with open(os.path.join(args.out, "progress.json"), "w") as f:
        json.dump(progress, f, indent=1, default=str)
    print(f"stopped after {time.time() - t0:.0f}s, {last_rows} input rows")
    spark.stop()


if __name__ == "__main__":
    main()
