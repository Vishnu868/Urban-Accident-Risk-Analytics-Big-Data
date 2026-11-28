"""Exploratory analytics: run every HiveQL block in hive/queries.sql and save the results.

    python src/eda.py                # all blocks -> results/eda/<name>.csv
    python src/eda.py --only hour_by_dow,yearly_summary
"""
import argparse
import os
import re
import time

from config import RESULTS, ROOT, spark_session


def parse_blocks(path):
    text = open(path, encoding="utf-8").read()
    parts = re.split(r"^-- name:\s*(\w+)\s*$", text, flags=re.M)
    blocks = {}
    for name, body in zip(parts[1::2], parts[2::2]):
        sql = "\n".join(l for l in body.splitlines() if not l.strip().startswith("--")).strip().rstrip(";")
        blocks[name] = sql
    return blocks


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--queries", default=os.path.join(ROOT, "hive", "queries.sql"))
    ap.add_argument("--only", default=None)
    args = ap.parse_args()
    spark = spark_session("UARA-eda")
    out = os.path.join(RESULTS, "eda")
    os.makedirs(out, exist_ok=True)
    blocks = parse_blocks(args.queries)
    want = args.only.split(",") if args.only else list(blocks)
    for name in want:
        t = time.time()
        pdf = spark.sql(blocks[name]).toPandas()
        pdf.to_csv(os.path.join(out, f"{name}.csv"), index=False)
        print(f"{name:28s} {len(pdf):5d} rows  {time.time() - t:5.1f}s")
        if len(pdf) <= 12:
            print(pdf.to_string(index=False))
    spark.stop()


if __name__ == "__main__":
    main()
