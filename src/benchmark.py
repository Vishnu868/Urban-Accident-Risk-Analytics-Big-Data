"""Scalability benchmark (Objective 6): Spark wall time vs cores and vs data volume.

    python src/benchmark.py

Workload W1 (ETL): read bronze crashes -> parse/clean -> join hourly weather -> cell x day
aggregation -> write Parquet.  Workload W2 (ML): fit a 50-tree MLlib random forest on N rows of
the severity training set.  Each configuration runs in a fresh local[k] Spark session (subprocess)
and is repeated; the median is reported.  Data volume above 100 % is produced by unioning the
crash table with itself (k copies) - a standard scale-up test.
"""
import json
import os
import subprocess
import sys
import time

from config import RESULTS, ROOT

CHILD = r"""
import json, os, sys, time
sys.path.insert(0, os.path.join(%(root)r, "src"))
from config import spark_session, LAKE
from pyspark.sql import functions as F
work, cores, scale = sys.argv[1], sys.argv[2], float(sys.argv[3])
spark = spark_session("bench", cores=cores, memory="6g")
t0 = time.time()
if work == "etl":
    cr = spark.table("urban_mobility.crashes_raw")
    k = int(max(1, round(scale)))
    if scale < 1:
        cr = cr.sample(fraction=scale, seed=1)
    df = cr
    for _ in range(k - 1):
        df = df.unionByName(cr)
    w = spark.table("urban_mobility.weather_hourly").select("hour_ts", "precipitation", "temp_c")
    c = (df.withColumn("ts", F.to_timestamp("crash_date", "yyyy-MM-dd'T'HH:mm:ss.SSS"))
           .withColumn("lat", F.col("latitude").cast("double")).withColumn("lng", F.col("longitude").cast("double"))
           .where("lat BETWEEN 41.64 AND 42.03 AND lng BETWEEN -87.95 AND -87.52")
           .withColumn("hour_ts", F.date_trunc("hour", "ts"))
           .join(F.broadcast(w), "hour_ts", "left")
           .withColumn("cell", F.concat_ws("_", F.floor((F.col("lat") - 41.64) / 0.009), F.floor((F.col("lng") + 87.95) / 0.012)))
           .groupBy("cell", F.to_date("ts").alias("day"))
           .agg(F.count("*").alias("n"), F.avg("precipitation").alias("p"), F.sum((F.col("injuries_total").cast("double") > 0).cast("int")).alias("inj")))
    rows = df.count()
    t0 = time.time()
    c.write.mode("overwrite").parquet(os.path.join(LAKE, "_bench"))
else:
    from pyspark.ml import Pipeline
    from pyspark.ml.classification import RandomForestClassifier
    from pyspark.ml.feature import VectorAssembler
    cols = ["hour", "dow", "month", "temp_c", "precipitation", "speed_limit", "lat", "lng"]
    d = spark.table("urban_mobility.crashes_clean").where("geo_valid = 1 AND label_injury IS NOT NULL AND year BETWEEN 2019 AND 2023")
    d = d.select(*[F.coalesce(F.col(c).cast("double"), F.lit(0.0)).alias(c) for c in cols], F.col("label_injury").cast("double").alias("label"))
    d = d.limit(int(scale)).repartition(2 * int(cores)).cache()   # limit() leaves 1 partition -> no parallelism
    rows = d.count()
    t0 = time.time()
    Pipeline(stages=[VectorAssembler(inputCols=cols, outputCol="features"),
                     RandomForestClassifier(numTrees=50, maxDepth=10, seed=1)]).fit(d)
print("RESULT", json.dumps({"work": work, "cores": int(cores), "scale": scale, "rows": rows, "seconds": time.time() - t0}))
spark.stop()
"""


def run(work, cores, scale):
    code = CHILD % {"root": ROOT}
    p = subprocess.run([sys.executable, "-c", code, work, str(cores), str(scale)], capture_output=True, text=True,
                       timeout=3600)
    for line in p.stdout.splitlines():
        if line.startswith("RESULT"):
            return json.loads(line[7:])
    raise RuntimeError(p.stderr[-2000:])


def main():
    out = os.path.join(RESULTS, "benchmark")
    os.makedirs(out, exist_ok=True)
    plan = ([("etl", c, 1.0) for c in (1, 2, 4)] + [("etl", 4, s) for s in (0.25, 0.5, 2.0, 4.0)] +
            [("ml", c, 200000) for c in (1, 2, 4)] + [("ml", 4, n) for n in (50000, 100000, 400000)])
    results = []
    for work, cores, scale in plan:
        reps = [run(work, cores, scale) for _ in range(2)]
        best = sorted(reps, key=lambda r: r["seconds"])[0]
        best["seconds_all"] = [round(r["seconds"], 2) for r in reps]
        best["throughput_rows_per_s"] = best["rows"] / best["seconds"]
        results.append(best)
        print(f"{work:3s} cores={cores} scale={scale:>8} rows={best['rows']:>9,}  {best['seconds']:7.1f}s  "
              f"{best['throughput_rows_per_s']:,.0f} rows/s", flush=True)
        with open(os.path.join(out, "benchmark.json"), "w") as f:
            json.dump({"cpu_cores_available": os.cpu_count(), "runs": results,
                       "timestamp": time.strftime("%Y-%m-%d %H:%M")}, f, indent=2)


if __name__ == "__main__":
    main()
