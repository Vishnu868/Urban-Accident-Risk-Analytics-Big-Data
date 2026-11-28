# Final chapters of the guide (code walkthrough, viva, glossary, references); executed after guide_content.py.
# flake8: noqa

# ================================================================== Synthetic sanity check
H1("Synthetic Sanity Check (not a result)")
SIMPLE("Before trusting a measuring device you test it on something whose answer you already know. We generated "
       "fake crash data with five planted hotspots and a known rain effect, ran the identical pipeline on it, and "
       "checked that the pipeline finds what we planted.")
TECH(["<font face='DVM'>scripts/make_synthetic.py</font> writes files in exactly the raw formats: 8 years of hourly "
      "weather (rain in 10 % of hours), 4 congestion regions, and Poisson crash arrivals with rate ×1.6 in rain and "
      "×1.4 in the evening peak; 30 % of crashes are drawn around 5 Gaussian hotspots (σ ≈ 450 m); "
      "P(injury) = σ(−2.2 + 1.2·dark + 1.5·pedestrian + 0.6·[limit ≥ 35]).",
      "Run with <font face='DVM'>UARA_DATA=data/synthetic UARA_RESULTS=results/synthetic_sanity</font> so it can "
      "never overwrite real results."])
if SYN_HOT:
    P(f"Result: Gi* flags {sum(v for k, v in SYN_HOT['gi_classes'].items() if k.startswith('hot'))} hot cells "
      f"({pc(SYN_HOT['hot_cells_area_share'])} of the area) that contain "
      f"{pc(SYN_HOT['hot_cells_share_of_crashes'])} of synthetic crashes — the planted share was 30 %. "
      "All five planted centres are recovered (figure).")
FIGURE("synthetic_hotspots.png", "SYNTHETIC data only: planted hotspot centres (blue circles) vs cells detected by "
       "Gi* (red).", 10)
SS = J("synthetic_sanity/severity_injury/metrics.json")
if SS:
    P(f"Severity model on synthetic data (true signal: darkness, pedestrian, speed limit): GBT full-feature test "
      f"ROC-AUC {f3(SS['results'].get('gbt__full', {}).get('test', {}).get('roc_auc'))}. Synthetic numbers are "
      "only a plumbing check and are never compared with the real results.")

# ================================================================== Original results
H1("Results Reported in the Original Project")
P("The original repository README (Team 12) describes the architecture, objectives and tech stack and shows how to "
  "train an MLlib random forest on 'e.g. the US-Accidents dataset' (Severity ≥ 3 = high risk, 80/20 random split, "
  "ROC-AUC and F1 printed). <b>It does not state any numeric results</b>, and the original data, models and outputs "
  "were lost, so there is nothing numeric to compare against. The differences between the original design and "
  "this rebuild are:")
TABLE([["Original design", "This rebuild", "Why"],
       ["US-Accidents (Kaggle), Severity ≥ 3", "Chicago crashes, injury / KSI labels",
        "public without login; true injury outcomes; matching real congestion feed"],
       ["Simulated traffic + weather + social events → Kafka", "Real CTA bus-GPS speeds + real crash reports replayed "
        "through Kafka; ERA5 weather", "use real data for every reported number"],
       ["80/20 random split", "train 2019–23 / val 2024 / test 2025", "random splits leak temporal information"],
       ["One RF classifier", "3 tasks × (baselines + LogReg/GLM + RF + GBT) + fusion ablation",
        "show the value of each model and source"],
       ["ZooKeeper Kafka (docker)", "Kafka 4.2 KRaft (no ZooKeeper), native or docker",
        "ZooKeeper mode was removed in Kafka 4"],
       ["Social-media signal (Flume)", "not used", "no real public feed available"]], [5, 5.8, 5.8])

# ================================================================== Code walkthrough
H1("Code Walkthrough")
SIMPLE("Where to find each piece and how to run it, in the order the data flows.")
CODE("""scripts/download_data.py     real data -> data/raw (resumable, verified)
scripts/setup_tools.sh       Hadoop 3.5 + Kafka 4.2 into tools/
src/config.py                paths, study period, 1 km grid, Spark session factory (local[4] + Hive)
src/ingest.py                raw CSV -> bronze Parquet + Hive tables
src/clean_fuse.py            cleaning, grid/region keys, weather + congestion fusion -> crashes_clean
src/build_panels.py          region_hour_panel, cell_day_panel (lags via window functions)
src/mapreduce/               hotspot_mapper.py, hotspot_reducer.py, run_mapreduce.py (Hadoop streaming)
hive/queries.sql + src/eda.py  16 HiveQL analytics -> results/eda/*.csv
src/hotspots.py              Moran's I, Gi*, BH-FDR, Mann-Kendall, KDE -> results/hotspots/
src/metrics.py               ROC/PR, F1 threshold, bootstrap CI, Poisson deviance, hit rate & PAI
src/severity_model.py        Model A (Spark MLlib pipelines)
src/risk_forecast.py         Models B and C + fusion ablation
streaming/producer.py        replay real events -> Kafka (or JSON files)
streaming/realtime_risk.py   Structured Streaming triage + zone risk/anomaly (foreachBatch)
streaming/run_demo.py        orchestrates replay + scoring + evaluation -> results/streaming/
src/benchmark.py             cores / data-volume scaling
src/dashboard.py             Folium map + Plotly dashboard
scripts/make_figures.py, scripts/make_guide_figures.py, docs/build_guide_pdf.py
tests/test_pipeline.py       pytest (metrics, Gi*, Moran, MapReduce, HiveQL parsing, Spark end-to-end)""")
H2("Key snippets")
P("<b>Point-in-box region join</b> (broadcast, non-equi):")
CODE("""r = F.broadcast(regions.select(F.col("region_id").cast("int").alias("r_id"), "west", "east", "south", "north"))
cond = (out.lng >= r.west) & (out.lng < r.east) & (out.lat >= r.south) & (out.lat < r.north)
j = out.join(r, cond, "left")""")
P("<b>Leak-free lag features</b> (window over epoch seconds, ending before the current hour):")
CODE("""w = Window.partitionBy("region_id").orderBy(F.col("hour_ts").cast("long"))
p = p.withColumn("y_prev24h", F.sum("y").over(w.rangeBetween(-86400, -1)))""")
P("<b>Previous-hour congestion</b> (shift the speed table forward by one hour, then equi-join):")
CODE("""prev = cong.select("region_id", (F.col("hour_ts") + F.expr("INTERVAL 1 HOUR")).alias("hour_ts"),
                   F.col("speed").alias("speed_prev_h"))""")
P("<b>MLlib pipeline</b> (Model A, tree version):")
CODE("""Pipeline(stages=[Imputer(...median...), StringIndexer(..., handleInvalid="keep") x k,
                 VectorAssembler(inputCols=num + idx, outputCol="features"),
                 GBTClassifier(labelCol="label", weightCol="w", maxIter=120, maxDepth=6, stepSize=0.1)])""")
P("<b>Streaming windows</b>:")
CODE("""ev.withWatermark("event_ts", "30 minutes").groupBy(F.window("event_ts", "1 hour"), "region_id")
  .agg(F.sum("is_crash").alias("crashes"), F.avg("speed").alias("live_speed"))
  .writeStream.outputMode("update").foreachBatch(ZoneScorer(spark, out)).start()""")
H2("How to run everything")
CODE("""pip install -r requirements.txt          # Python 3.10-3.13 + Java 17/21
bash scripts/run_all.sh                  # download -> batch -> models -> stream -> figures -> PDF
pytest -q                                # tests (add -m "not spark" for the fast subset)""")

# ================================================================== Viva
H1("Likely Questions (Viva / Review) and Answers")
sev_best = SEV.get("results", {}).get("gbt__full", {}).get("test", {}) if SEV else {}
sev_ctx = SEV.get("results", {}).get("gbt__context", {}).get("test", {}) if SEV else {}
QA = [
    ("Which dataset did you use and why not US-Accidents?",
     "City of Chicago 'Traffic Crashes – Crashes' (official, public, 2018–2025), fused with the city's CTA bus-GPS "
     "congestion estimates and ERA5 weather. US-Accidents needs a Kaggle login and its Severity measures traffic "
     "delay, not injury; Chicago gives real injury outcomes and a real matching traffic feed."),
    ("Is any result based on synthetic data?",
     "No. Synthetic data (with planted hotspots) was only used to check that the pipeline recovers known structure; "
     "it lives in results/synthetic_sanity/ and is labelled as such."),
    ("What makes this 'big data'?",
     f"Volume (~{ING.get('raw_csv_MB', 0):.0f} MB raw, ~0.9 M crashes, ~2 M-row panels), velocity (10-minute GPS "
     "speed stream, live reports), variety (tabular, aggregated GPS, gridded weather via JSON API) and veracity "
     "problems; processed with Spark, Hive, Hadoop MapReduce and Kafka in a Lambda architecture. On one 4-core "
     "machine it all runs in local mode; the same code runs on a cluster."),
    ("Why both MapReduce and Spark?",
     "The proposal names both. MapReduce shows the classic disk-based map/shuffle/reduce model; Spark does the "
     "same aggregation several times faster in memory and also runs SQL, ML and streaming. We verified both give "
     "identical per-cell counts."),
    ("How do you avoid data leakage?",
     "Forward-in-time splits; lag windows end before the target period; congestion is taken from the previous hour; "
     "typical speeds, seasonal means, imputation medians and category indices are fitted on training years only; "
     "thresholds are chosen on 2024 and the 2025 test year is touched once."),
    ("Your severity ROC-AUC is below 0.8. Is that bad?",
     f"Predicting injury from context only is genuinely hard (GBT context AUC {f3(sev_ctx.get('roc_auc'))}); adding "
     f"what the report says about the collision raises it to {f3(sev_best.get('roc_auc'))}. Injury depends on "
     "things no dataset records (seat belts, vehicle mass, exact impact speed). We report the honest number on a "
     "future year with confidence intervals, and compare against a baseline."),
    ("What are Gi* and Moran's I?",
     "Moran's I tests whether neighbouring cells have similar counts at all (global clustering). Getis-Ord Gi* is "
     "a local z-score: is this cell's neighbourhood total higher than the city average predicts? We correct the "
     "many local tests with the Benjamini–Hochberg false-discovery rate."),
    ("What is PAI?",
     "Predictive Accuracy Index = hit rate ÷ area share. If flagging 5 % of the city captures 25 % of crashes, "
     "PAI = 5: five times better than random placement."),
    ("Why a Poisson model for region-hours?",
     "Crash counts per hour are small non-negative integers whose variance grows with the mean — the Poisson "
     "assumption. The log link makes effects multiplicative (e.g. rain multiplies risk by a factor)."),
    ("Did fusing weather and congestion help?",
     "Measured by the ablation of Model C (Chapter 9.3) and the exposure-adjusted rates (Chapter 7.2). Rain raises "
     f"the hourly crash rate by about {((EXTRA.get('rain_rr_adj') or 1) - 1) * 100:.0f} % after adjusting for time of day."),
    ("What does the watermark do?",
     "It tells Spark how late an event may arrive (30 min). Windows older than the watermark are finalised and "
     "their state dropped, so memory stays bounded while slightly late events are still counted."),
    ("How is the streamed score guaranteed to match the batch score?",
     "The stream reuses the batch-layer PipelineModel and the same stream-static joins as the silver layer; "
     "run_demo.py compares both scores for every replayed report."),
    ("What would you do with more time / a cluster?",
     "Road-segment (not grid) analysis using the street network, exposure from traffic counts, real-time weather "
     "API instead of reanalysis, a production Kafka cluster with schema registry, model monitoring and retraining, "
     "and a citizen-report stream (e.g. 311) as the 'social' source."),
]
for q, a in QA:
    story.append(KeepTogether([Paragraph(f"<b>Q: {q}</b>", S["body"]),
                               Paragraph(f"<font color='#2E7D4F'><b>A:</b></font> {a}", S["body"]), Spacer(1, 3)]))

# ================================================================== Glossary
H1("Glossary")
GLOSS = [
    ("Bronze / silver / gold", "Data-lake layers: raw-but-typed, cleaned-and-fused, analysis-ready."),
    ("Broadcast join", "Spark ships a small table to every task so a big table can be joined without a shuffle."),
    ("Combiner", "A mini-reducer run on each mapper's output to cut network traffic."),
    ("Deviance (Poisson)", "Goodness-of-fit for count models; 0 = perfect. Deviance explained = 1 − D/D_null."),
    ("ERA5", "ECMWF global atmospheric reanalysis: hourly weather reconstructed from observations."),
    ("Event time", "When something happened (not when it was processed)."),
    ("FDR (Benjamini–Hochberg)", "Controls the expected share of false discoveries among many tests."),
    ("foreachBatch", "Structured-Streaming sink that runs arbitrary batch code on each micro-batch."),
    ("GBT", "Gradient-boosted trees: many small trees, each correcting the previous ones' errors."),
    ("Getis-Ord Gi*", "Local hotspot z-score of a cell's neighbourhood total."),
    ("HDFS", "Hadoop Distributed File System; here replaced by the local file system (standalone mode)."),
    ("Hive metastore", "Catalogue of tables (schemas, file locations) queried with HiveQL."),
    ("Kafka topic / partition", "Named, append-only log of messages / its parallel shards."),
    ("KDE", "Kernel density estimation: a smooth 'heat map' of point locations."),
    ("KRaft", "Kafka's built-in Raft metadata quorum that replaced ZooKeeper."),
    ("KSI", "Killed or seriously (incapacitating) injured."),
    ("Lambda architecture", "Batch layer + speed layer + serving layer."),
    ("Mann–Kendall test", "Non-parametric test for a monotonic trend."),
    ("Micro-batch", "Small batch of new stream data processed each trigger."),
    ("Moran's I", "Global spatial autocorrelation statistic (−1 … 1)."),
    ("PAI", "Predictive Accuracy Index = hit rate / area share."),
    ("Parquet", "Compressed columnar file format."),
    ("PR-AUC", "Area under precision-recall curve; informative when positives are rare."),
    ("ROC-AUC", "Probability a random positive is ranked above a random negative."),
    ("Schema-on-read", "Store data as-is and impose types when reading/cleaning."),
    ("Watermark", "Bound on event lateness after which window state is finalised."),
]
TABLE([["Term", "Meaning"]] + [[a, b] for a, b in GLOSS], [4.4, 12.2])

# ================================================================== References
H1("References")
for r in [
    "City of Chicago. Traffic Crashes – Crashes. Chicago Data Portal, dataset 85ca-t3if (accessed Nov 2026).",
    "City of Chicago. Chicago Traffic Tracker – Historical Congestion Estimates by Region 2018–2026, dataset kf7e-cur8.",
    "H. Hersbach et al. The ERA5 global reanalysis. Q. J. R. Meteorol. Soc. 146:1999–2049, 2020; served by the "
    "Open-Meteo historical weather API.",
    "J. Dean, S. Ghemawat. MapReduce: simplified data processing on large clusters. OSDI, 2004.",
    "M. Zaharia et al. Apache Spark: a unified engine for big data processing. CACM 59(11), 2016.",
    "M. Armbrust et al. Structured Streaming: a declarative API for real-time applications in Apache Spark. SIGMOD, 2018.",
    "J. Kreps, N. Narkhede, J. Rao. Kafka: a distributed messaging system for log processing. NetDB, 2011.",
    "A. Thusoo et al. Hive – a warehousing solution over a map-reduce framework. VLDB, 2009.",
    "N. Marz, J. Warren. Big Data: Principles and best practices of scalable realtime data systems (Lambda "
    "architecture). Manning, 2015.",
    "A. Getis, J. K. Ord. The analysis of spatial association by use of distance statistics. Geographical Analysis "
    "24(3), 1992.",
    "P. A. P. Moran. Notes on continuous stochastic phenomena. Biometrika 37, 1950.",
    "Y. Benjamini, Y. Hochberg. Controlling the false discovery rate. JRSS-B 57(1), 1995.",
    "S. Chainey, L. Tompson, S. Uhlig. The utility of hotspot mapping for predicting spatial patterns of crime. "
    "Security Journal 21, 2008 (PAI).",
    "L. Breiman. Random forests. Machine Learning 45, 2001.",
    "J. H. Friedman. Greedy function approximation: a gradient boosting machine. Annals of Statistics 29(5), 2001.",
    "P. McCullagh, J. A. Nelder. Generalized Linear Models, 2nd ed. Chapman & Hall, 1989.",
    "D. Lord, F. Mannering. The statistical analysis of crash-frequency data: a review. Transportation Research "
    "Part A 44(5), 2010.",
    "A. Theofilatos, G. Yannis. A review of the effect of traffic and weather "
    "characteristics on road safety. Accident Analysis & Prevention 72:244-256, 2014.",
]:
    story.append(Paragraph(r, S["bullet"], bulletText="•"))
