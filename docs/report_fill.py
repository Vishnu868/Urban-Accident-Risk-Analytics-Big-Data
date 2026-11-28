"""Assemble REPORT.md from docs/report_head.md + docs/report_tail.md, filling {PLACEHOLDERS} from results/."""
import json
import os

R = os.path.join(os.path.dirname(__file__), "..")
J = lambda p: json.load(open(os.path.join(R, "results", p)))  # noqa: E731
ing, cln = J("ingestion_stats.json"), J("cleaning_stats.json")
st, bm = J("streaming/summary.json"), J("benchmark/benchmark.json")

ABSTRACT = (
    "We rebuild a multi-source big-data system for urban accident-risk analytics and evaluate it end to end on real "
    "public data from Chicago: 877,921 police-reported crashes (2018–2025), 1.72 million region-hours of CTA bus-GPS "
    "congestion estimates and 70,128 hours of ERA5 weather. A Lambda architecture ingests the sources into a Parquet "
    "data lake registered in a Hive metastore, cleans and fuses them with Apache Spark (point-in-region joins, "
    "weather of the crash hour, bus speed of the previous hour), cross-checks a Hadoop MapReduce aggregation against "
    "Spark (identical in 667/667 cells), and serves a Kafka + Spark Structured Streaming speed layer that reuses the "
    "batch models. Crash risk is strongly clustered (Moran's I = 0.55): 61 Getis-Ord Gi* hot-spot cells covering 9 % "
    "of the city hold 22 % of crashes. Per hour of exposure, rain raises the crash rate by 15 % (95 % CI 14–16 %) after "
    "adjusting for time of day. On the unseen test year 2025, a gradient-boosted-tree model predicts whether a "
    "reported crash involves an injury with ROC-AUC 0.829 (0.683 from pre-crash context alone), and KSI crashes with "
    "ROC-AUC 0.856; a next-day 1 km hotspot forecast reaches ROC-AUC 0.774 and PAI 3.6 at 5 % of the area, slightly "
    "above a historical map (0.770); next-hour regional crash counts are forecast with 20.6 % Poisson deviance "
    "explained versus 19.8 % for a seasonal baseline. An ablation shows that the fused weather and congestion inputs "
    "do not measurably improve the hourly regional forecast, which we report as a negative result. "
    f"The speed layer scored {st['crash_reports_scored']:,} replayed crash reports with a median end-to-end latency "
    f"of {st['latency_s']['p50']:.1f} s.")

QUALITY = (
    f"Of {cln['rows']:,} crash records (2018–2025), {cln['rows'] - cln['geo_valid']:,} lack valid coordinates "
    f"({(cln['rows'] - cln['geo_valid']) / cln['rows']:.1%}), no duplicates were found, {cln['rows'] - cln['with_label']:,} "
    f"lack injury fields, and {cln['with_congestion']:,} ({cln['with_congestion'] / cln['rows']:.1%}) received a "
    "previous-hour bus speed (gaps in the Traffic Tracker feed and crashes outside its 29 regions). Within 2019–2025 "
    "(758,969 crashes): 49,728 have weather 'UNKNOWN', 40,439 lighting 'UNKNOWN', 2,398 an invalid speed limit and "
    "54,589 an estimated date. Rules are listed in §6.3; all counts are produced by the HiveQL block `data_quality` "
    "(`results/eda/data_quality.csv`) and `results/cleaning_stats.json`.")

INGEST = (f"Result: {ing['raw_csv_MB']:.0f} MB of CSV became {ing['bronze_parquet_MB']:.0f} MB of Parquet "
          f"({ing['raw_csv_MB'] / ing['bronze_parquet_MB']:.1f}× smaller) in {ing['total_seconds']:.0f} s; cleaning and "
          f"fusion took {cln['seconds']:.0f} s.")

z, zb, mb = st.get("zone_forecast_vs_observed") or {}, st.get("zone_seasonal_baseline") or {}, st["micro_batches"]
STREAM = "\n".join([
    "| Measurement | Value |", "|---|---|",
    f"| Events replayed (event-time order, 3,600× real time) | {st['crash_reports_scored'] + mb.get('zones', {}).get('rows', 0) - st['crash_reports_scored']:,} into the zone query; {st['crash_reports_scored']:,} crash reports triaged |",
    f"| End-to-end latency, Kafka timestamp → scored (p50 / p95 / max) | {st['latency_s']['p50']:.1f} s / {st['latency_s']['p95']:.1f} s / {st['latency_s']['max']:.1f} s |",
    f"| Micro-batches (triage / zones), median duration | {mb['triage']['batches']} / {mb['zones']['batches']}, {mb['triage']['median_duration_ms'] / 1000:.1f} s / {mb['zones']['median_duration_ms'] / 1000:.1f} s |",
    f"| Streamed vs batch P(injury), same records (n = {st['batch_agreement']['n']:,}) | max abs. difference {st['batch_agreement']['max_abs_diff']:.1e} |",
    f"| PRIORITY flags (2024 threshold) | {st['priority_flagged']:,} reports; injury share {st['triage_quality']['injury_rate_flagged']:.1%} vs {st['triage_quality']['injury_rate_not_flagged']:.1%} unflagged; recall {st['triage_quality']['recall']:.1%} |",
    f"| Region-hour windows scored / Poisson anomaly alerts (p < 0.01) / HIGH next-hour | {st['region_windows']:,} / {st['anomaly_alerts']} / {st['high_risk_next_hour']} |",
    (f"| Streamed next-hour forecasts vs observed: deviance explained (seasonal baseline) | {z['deviance_explained']:.1%} ({zb['deviance_explained']:.1%}), n = {z['n']:,} |" if z else "| Streamed forecasts | n/a |"),
])
runs = bm["runs"]
g = {(r["work"], r["cores"], r["scale"]): r["seconds"] for r in runs}
e1, e4 = g[("etl", 1, 1.0)], g[("etl", 4, 1.0)]
m1, m4 = g[("ml", 1, 200000)], g[("ml", 4, 200000)]
BENCH = "\n".join([
    "| Workload | 1 core | 2 cores | 4 cores | Speed-up (4 vs 1) |", "|---|---|---|---|---|",
    f"| ETL on 877,921 crashes (parse, clean, weather join, cell × day aggregation, write) | {e1:.1f} s | {g[('etl', 2, 1.0)]:.1f} s | {e4:.1f} s | {e1 / e4:.2f}× |",
    f"| Random-forest training, 200k rows, 50 trees | {m1:.1f} s | {g[('ml', 2, 200000)]:.1f} s | {m4:.1f} s | {m1 / m4:.2f}× |",
    "", "| ETL data volume (4 cores) | 0.25× | 0.5× | 1× | 2× | 4× |", "|---|---|---|---|---|---|",
    "| Rows | " + " | ".join(f"{next(r['rows'] for r in runs if r['work'] == 'etl' and r['cores'] == 4 and r['scale'] == s):,}" for s in (0.25, 0.5, 1.0, 2.0, 4.0)) + " |",
    "| Wall time | " + " | ".join(f"{g[('etl', 4, s)]:.1f} s" for s in (0.25, 0.5, 1.0, 2.0, 4.0)) + " |",
    "",
    f"Each configuration runs in a fresh `local[k]` session (best of two runs). The 1× ETL job is small (≈5 s) and "
    f"dominated by fixed costs (JVM/session start-up, Parquet footers, planning), so adding cores helps only "
    f"{e1 / e4:.2f}×. Weak scaling is good: 16× more data (0.25× → 4×) costs only "
    f"{g[('etl', 4, 4.0)] / g[('etl', 4, 0.25)]:.1f}× more time, and throughput rises from "
    f"{0.25 * 877921 / g[('etl', 4, 0.25)] / 1e3:.0f}k to {3511684 / g[('etl', 4, 4.0)] / 1e3:.0f}k rows/s. Random-forest "
    f"training speeds up {m1 / m4:.2f}× from 1 to 4 cores; its time grows sub-linearly with rows "
    f"(50k: {g[('ml', 4, 50000)]:.0f} s, 400k: {g[('ml', 4, 400000)]:.0f} s). Hadoop MapReduce took 46.7 s for the "
    "per-cell count that Spark computes in 7.1 s."])

head = open(os.path.join(R, "docs", "report_head.md")).read()
tail = open(os.path.join(R, "docs", "report_tail.md")).read()
for k, v in dict(ABSTRACT=ABSTRACT, QUALITY=QUALITY, INGEST=INGEST, N_CRASH=f"{cln['rows']:,}",
                 N_CONG=f"{ing['congestion_hourly_raw']['rows']:,}", N_WX=f"{ing['weather_hourly_raw']['rows']:,}",
                 N_STUDY="758,969", STREAM=STREAM, BENCH=BENCH).items():
    head, tail = head.replace("{" + k + "}", v), tail.replace("{" + k + "}", v)
open(os.path.join(R, "REPORT.md"), "w").write(head + "\n" + tail)
print("wrote REPORT.md")
