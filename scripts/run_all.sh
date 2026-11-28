#!/usr/bin/env bash
# Reproduce every number in REPORT.md, start to end (CPU only; ~1.5-3 h on 4 cores / 16 GB).
#   bash scripts/run_all.sh            # real data
#   bash scripts/run_all.sh synthetic  # SYNTHETIC sanity check only (results/synthetic_sanity/)
# Long stages are safe to re-run: downloads resume, Spark stages overwrite their tables.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p logs
run() { echo "== $* ($(date +%T))"; python3 "$@"; }

if [ "${1:-real}" = "synthetic" ]; then
  export UARA_DATA=data/synthetic UARA_RESULTS=results/synthetic_sanity
  run scripts/make_synthetic.py --out data/synthetic/raw
  for s in ingest clean_fuse build_panels hotspots; do run src/$s.py; done
  run src/severity_model.py --models logistic_regression,gbt
  run src/risk_forecast.py --task region_hour
  exit 0
fi

run scripts/download_data.py                 # ~600 MB: crashes, congestion, weather (resumable)
bash scripts/setup_tools.sh                  # Hadoop 3.5 + Kafka 4.2 into tools/
# ---- batch layer (Spark local mode + Hive metastore)
run src/ingest.py                            # raw CSV -> bronze Parquet + Hive tables
run src/clean_fuse.py                        # cleaning + weather/congestion fusion -> silver
run src/build_panels.py                      # region-hour and cell-day panels -> gold
run src/mapreduce/run_mapreduce.py           # Hadoop-streaming MapReduce + cross-check vs Spark
run src/eda.py                               # HiveQL analytics (hive/queries.sql)
run src/hotspots.py                          # Moran's I, Gi*, emerging hotspots, KDE
run src/severity_model.py                    # task A (injury), context vs full features
run src/severity_model.py --label ksi --feature-sets full --models logistic_regression,gbt
run src/risk_forecast.py --task region_hour  # task C + fusion ablation
run src/risk_forecast.py --task cell_day     # task B
# ---- speed layer (Kafka + Spark Structured Streaming)
bash scripts/kafka.sh start
run streaming/run_demo.py --source kafka --speedup 3600
bash scripts/kafka.sh stop
# ---- evaluation, dashboards, figures, docs
run src/benchmark.py
run scripts/report_numbers.py
run src/dashboard.py
run scripts/make_figures.py
run src/export_hive_ddl.py
run scripts/make_guide_figures.py
run docs/report_fill.py                      # REPORT.md from docs/report_head.md + report_tail.md
run docs/build_guide_pdf.py
