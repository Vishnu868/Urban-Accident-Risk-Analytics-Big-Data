# Urban Accident Risk Analytics: Multi-Source Big Data Fusion for Predictive Urban Mobility

**Project Report · Course 22AIE312 Big Data Analytics · Team 12 · Amrita Vishwa Vidyapeetham, Coimbatore**

Dodla Nithya Sai · M. Vishnu Vardhan · P. Sreekar Reddy · S. Beena Reddy

---

## Abstract

{ABSTRACT}

## 1. Introduction

Road crashes are one of the largest preventable harms in cities. Every crash a police officer attends becomes a
record with a time, a place, the weather and road conditions and the injuries; city buses report their position
every few seconds; weather services record every hour. Each source on its own answers only part of the question
"where and when is it dangerous to travel, and how dangerous?". This project builds a Lambda-style big-data
system that ingests all three sources, cleans and fuses them at scale, finds statistically significant crash
hotspots, trains risk models, and scores a live event stream with the same models.

## 2. Problem Statement

Urban transport networks generate large volumes of heterogeneous, real-time data: traffic sensors and GPS, weather
feeds and incident reports. Traditional systems cannot process and fuse this data fast enough to produce timely,
accurate risk predictions.

> How can a unified big-data pipeline fuse crash records, traffic-speed streams and weather into real-time accident
> risk scores and hotspot maps, and how accurate are such predictions on a future year?

## 3. Objectives

| # | Objective (from the proposal) | Where it is met |
|---|---|---|
| 1 | Design a big-data architecture for real-time mobility analytics | Lambda architecture, §6.1 |
| 2 | Ingest streaming and batch data | Spark batch ingestion + Kafka topics, §6.2, §6.8 |
| 3 | Preprocess large-scale data with Hadoop MapReduce and Spark | Spark cleaning/fusion, Hadoop-streaming job, §6.3–6.4 |
| 4 | Build ML models that forecast accident risk | Models A, B, C with baselines, §6.6, §7.3–7.5 |
| 5 | Visualise risk hotspots and mobility patterns | Gi*/KDE maps, Folium map, Plotly dashboard, §7.2, §7.7 |
| 6 | Evaluate scalability, accuracy and performance | 2025 test metrics, streaming and scaling benchmarks, §7.6–7.7 |

## 4. Dataset

### 4.1 Choice of dataset

The original README pointed to "e.g. the US-Accidents dataset". We instead use the City of Chicago's open data,
for five reasons: (1) it is official and public with no login (US-Accidents requires a Kaggle account);
(2) it records **real injury outcomes** (US-Accidents' `Severity` measures traffic delay, not harm), so we can model
injury and KSI (killed or seriously injured), the standard road-safety targets; (3) coordinates are precise
enough for 1 km hotspot analysis; (4) the same city publishes a **real traffic-speed feed** derived from bus GPS,
which turns the proposal's multi-source fusion from a simulation into real data; (5) at ~0.9 million crashes plus
~1.7 million congestion region-hours it is large enough to exercise big-data tooling while still fitting a
CPU-only machine. No subset was needed: the **full** 2018–2025 data is used.

| Source | Content | Size used |
|---|---|---|
| **Chicago Traffic Crashes – Crashes** (Socrata `85ca-t3if`) | every police-reported crash: time, lat/lon, posted speed limit, control device, police weather, lighting, road surface, trafficway, alignment, road defect, collision type, cause, units, injuries by severity | {N_CRASH} crashes 2018-01 … 2025-12 (35 of 48 columns) |
| **Chicago Traffic Tracker – Historical Congestion Estimates by Region** (`kf7e-cur8`) | CTA bus-GPS speed estimates for 29 rectangular regions every 10 min | {N_CONG} region-hours (aggregated server-side) + one raw week (28,710 readings) for streaming |
| **Open-Meteo historical weather (ERA5 reanalysis)** | hourly temperature, humidity, dew point, precipitation, rain, snowfall, snow depth, cloud, wind, gusts, WMO code, day/night at the Loop | {N_WX} hours 2018–2025 |

2018 is used only to warm up lag features; the study period is 2019–2025 ({N_STUDY} crashes). Data are
downloaded by `scripts/download_data.py` (monthly/yearly chunks, retries with back-off, `.part` files renamed on
completion so interrupted runs resume, crash months verified against a server-side `count(*)`).

### 4.2 What could not be used as real data

The proposal also lists social-media incident reports (via Flume) and an operational database (via Sqoop). No
public, licence-compatible historical social-media feed exists for Chicago, so it is **not** part of any reported
result (it was not simulated); live police crash reports play the role of incident reports in the stream. There is
no source RDBMS, so Spark reads the exported files directly (the Sqoop role).

## 5. Data Quality (Veracity)

{QUALITY}

## 6. Architecture and Methodology

![Figure 1. System architecture (Lambda): real sources, ingestion, data lake, batch processing, MLlib models and serving.](docs/figures/guide_architecture.png)

### 6.1 Architecture

* **Batch layer** – Apache Spark 4.0.1 in local mode (`local[4]`, 6–8 GB driver, 16 shuffle partitions) over a
  Parquet data lake with bronze → silver → gold layers, every table registered in a Hive metastore (database
  `urban_mobility`, embedded Derby; DDL exported to `hive/schema.sql`); HiveQL analytics (`hive/queries.sql`); a
  Hadoop 3.5.0 MapReduce job (Hadoop streaming, standalone mode).
* **Speed layer** – Apache Kafka 4.2 (KRaft mode, no ZooKeeper; topics `crash_reports`, `traffic_speed`) and Spark
  Structured Streaming scoring live events with the batch-layer models.
* **Serving** – Folium hotspot map, Plotly dashboard, Parquet/Hive alert tables.

![Figure 2. Data-lake layers.](docs/figures/guide_layers.png)

### 6.2 Ingestion (bronze)

`src/ingest.py` reads the crash CSVs **schema-on-read** (every column as string, so no record can be lost at
ingestion), tags each row with source, file and load time, and writes Parquet partitioned by year; weather and
congestion use explicit schemas. {INGEST}

### 6.3 Cleaning and multi-source fusion (silver)

`src/clean_fuse.py`:

* de-duplicate on `crash_record_id`; parse timestamps; keep 2018-01-01 … 2025-12-31;
* coordinates must lie in the Chicago box 41.64–42.03 N, 87.95–87.52 W, else `geo_valid = 0` (kept for city-wide
  counts, excluded from spatial analysis and models);
* posted speed limits outside 5–70 mph → NULL; categories upper-cased with NULL → `UNKNOWN`; blank Y/N flags → 0;
  numbers parsed with `try_cast` (Spark 4 ANSI mode rejected `"2.0"` in an integer column);
* **grid cell**: row = ⌊(lat − 41.64)/0.009⌋, col = ⌊(lng + 87.95)/0.012⌋ (≈ 1.00 km × 0.99 km);
* **congestion region**: broadcast non-equi (point-in-box) join with the 29 Traffic-Tracker rectangles;
* **weather fusion**: ERA5 values of the crash hour (broadcast equi-join), plus 3-hour precipitation/snow sums and
  wet / snowing / fog flags;
* **congestion fusion**: the region's bus-GPS speed in the **previous hour** (a crash slows traffic, so the same
  hour would leak the outcome) and the ratio to the typical speed, defined as the median for region × day-of-week ×
  hour over the training years 2019–2023 only;
* labels: `injury = injuries_total > 0`, `KSI = injuries_fatal + injuries_incapacitating > 0`.

### 6.4 MapReduce

`src/mapreduce/hotspot_mapper.py` parses each raw CSV line, applies the same validity rules and emits
`(cell_id, 1, injury, ksi)`; `hotspot_reducer.py` (also used as combiner) sums per key. The job runs on Hadoop
3.5.0 in standalone mode (LocalJobRunner: real map → combine → shuffle/sort → reduce, local file system instead of
HDFS) and is cross-checked against the equivalent Spark aggregation.

![Figure 3. The MapReduce hotspot-count job.](docs/figures/guide_mapreduce.png)

### 6.5 Gold panels and hotspot statistics

`src/build_panels.py` builds two analysis-ready panels:

* **region_hour_panel** – every region × every hour (2018-04-08 … 2025-12-31): target y = crashes; features =
  hour, weekday, month, weekend, US-holiday flag, 12 ERA5 variables, previous-hour bus speed / typical speed /
  ratio / missing flag / bus count, lagged counts over the previous 1 h, 24 h and 7 days (Spark window functions
  with `rangeBetween` on epoch seconds, ending before the target hour), and the 2019–2023 mean for region ×
  hour-of-week.
* **cell_day_panel** – every cell with ≥ 1 crash in 2019–2023 × every day 2019–2025: target = any crash; features =
  counts over the previous 1/7/28/91/365 days, the 8-neighbour count over 28 days (spatial lag), training-period
  cell crash and injury rates, row/column, calendar and daily weather.

`src/hotspots.py` computes, on the 1 km grid with binary queen-contiguity weights w_ij:

* **Global Moran's I** = (n / S₀) · Σᵢ Σⱼ wᵢⱼ zᵢ zⱼ / Σᵢ zᵢ² (z = x − x̄, S₀ = Σ wᵢⱼ), permutation test (199);
* **Getis-Ord Gi\*** with Nᵢ = {i} ∪ neighbours: Gᵢ\* = (Σ_{j∈Nᵢ} xⱼ − x̄·|Nᵢ|) / (s·√[(n|Nᵢ| − |Nᵢ|²)/(n − 1)]),
  two-sided normal p-values corrected with the **Benjamini–Hochberg** FDR; classes hot/cold at 90/95/99 %;
* **emerging hotspots**: Mann–Kendall trend (Kendall's τ of yearly counts 2019–2025) → intensifying / diminishing
  / persistent;
* **kernel density**: binned Gaussian KDE (all points on a 0.002° lattice, Gaussian bandwidth h = 400 m).

### 6.6 Risk models (Spark MLlib)

All three tasks use the same forward-in-time split: **train 2019–2023, validation 2024, test 2025**.

![Figure 4. Forward-in-time split.](docs/figures/guide_splits.png)

* **Model A – crash severity**: P(injury | crash) (and P(KSI | crash)). Feature set *context* = what is knowable
  before a crash (time, ERA5 weather, previous-hour bus speed, location, speed limit, police weather, lighting,
  surface, control device, trafficway, alignment, defect, intersection/work-zone flags, region); *full* = context +
  report content (first collision type, primary cause, hit-and-run, units). Models: prior-rate baseline, logistic
  regression (one-hot, standardised, L2 λ = 10⁻³), random forest (100 trees, depth 10, √p features), GBT (120
  trees, depth 6, η = 0.1, 80 % subsampling). Balanced weights w₊ = 0.5/p, w₋ = 0.5/(1 − p); median imputation
  and category indexing fitted on training data; the F1-optimal threshold chosen on 2024 is frozen for 2025.
  95 % CIs of ROC-AUC by 200 bootstrap resamples.
* **Model B – cell-day hotspot forecast**: P(≥ 1 crash in cell c on day d). Baselines: the static historical
  hotspot map (2019–2023 cell rate) and the last-28-day count. Models: logistic regression, random forest (80
  trees, depth 10), GBT (100 trees, depth 6). Metrics: ROC-AUC, PR-AUC, and the hotspot-policing metrics hit rate
  and **PAI = hit rate / area share** when the top 1/5/10 % of cells are flagged each day.
* **Model C – region-hour count forecast**: E[crashes in region r, hour t]. Baselines: seasonal region ×
  hour-of-week mean, last-7-days rate. Models: Poisson GLM (log μ = β₀ + βᵀx), random-forest and GBT regressors.
  Metrics: mean Poisson deviance D = (2/n) Σ [y log(y/μ) − (y − μ)], **deviance explained** 1 − D/D_null (D_null
  uses the 2025 mean), MAE, RMSE, ROC-AUC of μ for "any crash", and the share of crashes in the 3 highest-forecast
  regions each hour. **Fusion ablation**: GBT retrained without weather, without congestion, and without both.

### 6.7 Exposure-adjusted weather effect

Crash counts alone cannot show a weather effect (it rarely rains). With ERA5 we know the exposure: the crash rate
in state s is λ_s = crashes_s / hours_s. To remove the time-of-day confounder we use indirect standardisation over
clock hour h: RR_adj = Σ_h C_{s,h} / Σ_h H_{s,h}·λ_{dry,h}, with a Poisson 95 % CI.

### 6.8 Speed layer

`streaming/producer.py` replays the real week 2025-06-02 … 06-08 (test year) – 28,710 ten-minute bus-speed readings
and that week's crash reports with outcome fields removed – into Kafka in event-time order at 3,600× real time.
`streaming/realtime_risk.py` runs two Structured Streaming queries (trigger 5 s):

1. **Triage** – Kafka → JSON → stream-static joins (region box, weather of the hour, previous-hour speed, typical
   speed) → the saved GBT *full* PipelineModel → P(injury) and a PRIORITY flag at the 2024 threshold → Parquet sink
   (checkpointed).
2. **Zones** – union of both streams → 1-hour event-time windows per region with a 30-minute watermark (update
   mode) → `foreachBatch`: live mean bus speed and crash count; next-hour expectation μ from the region-hour GBT
   with the live speed as congestion input; Poisson anomaly test p = P(N ≥ k | μ) of the observed count k against
   the forecast made one hour earlier (alert if p < 0.01).

`streaming/run_demo.py` measures latency (Kafka timestamp → scored), throughput, agreement between streamed and
batch scores of the same records, and the accuracy of the streamed forecasts.

![Figure 5. Event-time windows and watermark.](docs/figures/guide_streaming_windows.png)
