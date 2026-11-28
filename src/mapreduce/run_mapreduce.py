"""Run the hotspot-count MapReduce job with Hadoop streaming and cross-check it against Spark.

    python src/mapreduce/run_mapreduce.py                 # uses tools/hadoop (scripts/setup_tools.sh)
    python src/mapreduce/run_mapreduce.py --engine local  # same mapper/reducer through a Unix pipe

Hadoop runs in standalone (local) mode: the LocalJobRunner executes real map, combine, shuffle/sort
and reduce phases on the local file system instead of HDFS. The per-cell totals are compared with
the Spark aggregation of urban_mobility.crashes_clean, which applies the same rules.
"""
import argparse
import glob
import json
import os
import shutil
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, ".."))
from config import RAW, RESULTS, ROOT, spark_session  # noqa: E402


def run_hadoop(inp, out, reducers):
    home = os.environ.get("HADOOP_HOME", os.path.join(ROOT, "tools", "hadoop"))
    jar = glob.glob(os.path.join(home, "share", "hadoop", "tools", "lib", "hadoop-streaming-*.jar"))[0]
    m, r = os.path.join(HERE, "hotspot_mapper.py"), os.path.join(HERE, "hotspot_reducer.py")
    cmd = [os.path.join(home, "bin", "hadoop"), "jar", jar, "-D", f"mapreduce.job.reduces={reducers}",
           "-D", "mapreduce.job.name=uara-hotspot-cells", "-files", f"{m},{r}",
           "-mapper", "python3 hotspot_mapper.py", "-combiner", "python3 hotspot_reducer.py",
           "-reducer", "python3 hotspot_reducer.py", "-input", inp, "-output", out]
    log = subprocess.run(cmd, capture_output=True, text=True)
    if log.returncode != 0:
        raise RuntimeError(log.stderr[-3000:])
    counters = {}
    for line in log.stderr.splitlines():
        line = line.strip()
        for k in ("Map input records", "Map output records", "Combine input records", "Combine output records",
                  "Reduce input records", "Reduce output records", "Launched map tasks", "Launched reduce tasks"):
            if line.startswith(k + "="):
                counters[k] = int(line.split("=")[1])
    return counters


def run_local(inp, out):
    os.makedirs(out)
    files = sorted(glob.glob(os.path.join(inp, "*.csv")))
    cmd = (f"cat {' '.join(files)} | python3 {HERE}/hotspot_mapper.py | LC_ALL=C sort -k1,1 | "
           f"python3 {HERE}/hotspot_reducer.py > {out}/part-00000")
    subprocess.run(cmd, shell=True, check=True)
    return {}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--engine", choices=["hadoop", "local"], default="hadoop")
    ap.add_argument("--input", default=os.path.join(RAW, "crashes"))
    ap.add_argument("--reducers", type=int, default=4)
    ap.add_argument("--no-check", action="store_true")
    args = ap.parse_args()
    out = os.path.join(os.path.dirname(RAW), "mapreduce_out")
    shutil.rmtree(out, ignore_errors=True)
    t = time.time()
    counters = run_hadoop(args.input, out, args.reducers) if args.engine == "hadoop" else run_local(args.input, out)
    secs = time.time() - t
    mr = {}
    for f in glob.glob(os.path.join(out, "part-*")):
        for line in open(f):
            k, a, b, c = line.rstrip("\n").split("\t")
            mr[k] = (int(a), int(b), int(c))
    res = {"engine": args.engine, "seconds": round(secs, 1), "cells": len(mr),
           "crashes": sum(v[0] for v in mr.values()), "injury_crashes": sum(v[1] for v in mr.values()),
           "ksi_crashes": sum(v[2] for v in mr.values()), "counters": counters}
    if not args.no_check:
        from pyspark.sql import functions as F
        spark = spark_session("UARA-mr-check")
        t = time.time()
        sp = (spark.table("urban_mobility.crashes_clean").where("geo_valid = 1 AND year BETWEEN 2019 AND 2025")
              .groupBy("cell_id").agg(F.count("*").alias("n"), F.sum("label_injury").alias("inj"),
                                      F.sum("label_ksi").alias("ksi")).toPandas())
        res["spark_seconds"] = round(time.time() - t, 1)
        spark.stop()
        s = {r.cell_id: (int(r.n), int(r.inj or 0), int(r.ksi or 0)) for r in sp.itertuples()}
        res["spark_cells"], res["spark_crashes"] = len(s), sum(v[0] for v in s.values())
        res["cells_identical"] = sum(1 for k in s if mr.get(k) == s[k])
        res["max_abs_diff"] = max(abs(mr.get(k, (0, 0, 0))[0] - s.get(k, (0, 0, 0))[0]) for k in set(s) | set(mr))
    os.makedirs(os.path.join(RESULTS, "mapreduce"), exist_ok=True)
    with open(os.path.join(RESULTS, "mapreduce", f"summary_{args.engine}.json"), "w") as f:
        json.dump(res, f, indent=2)
    with open(os.path.join(RESULTS, "mapreduce", "cell_counts.tsv"), "w") as f:
        f.write("cell_id\tcrashes\tinjury_crashes\tksi_crashes\n")
        for k in sorted(mr, key=lambda k: -mr[k][0]):
            f.write(f"{k}\t" + "\t".join(map(str, mr[k])) + "\n")
    print(json.dumps(res, indent=2))


if __name__ == "__main__":
    main()
