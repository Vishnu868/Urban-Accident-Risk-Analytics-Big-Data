# Urban Accident Risk Analytics: Multi-Source Big Data Fusion for Predictive Urban Mobility

**Project Report · Course 22AIE312 Big Data Analytics · Team 12 · Amrita Vishwa Vidyapeetham, Coimbatore**

Dodla Nithya Sai · M. Vishnu Vardhan · P. Sreekar Reddy · S. Beena Reddy

---

## Abstract

We rebuild a multi-source big-data system for urban accident-risk analytics and evaluate it end to end on real public data from Chicago: 877,921 police-reported crashes (2018–2025), 1.72 million region-hours of CTA bus-GPS congestion estimates and 70,128 hours of ERA5 weather. A Lambda architecture ingests the sources into a Parquet data lake registered in a Hive metastore, cleans and fuses them with Apache Spark (point-in-region joins, weather of the crash hour, bus speed of the previous hour), cross-checks a Hadoop MapReduce aggregation against Spark (identical in 667/667 cells), and serves a Kafka + Spark Structured Streaming speed layer that reuses the batch models. Crash risk is strongly clustered (Moran's I = 0.55): 61 Getis-Ord Gi* hot-spot cells covering 9 % of the city hold 22 % of crashes. Per hour of exposure, rain raises the crash rate by 15 % (95 % CI 14–16 %) after adjusting for time of day. On the unseen test year 2025, a gradient-boosted-tree model predicts whether a reported crash involves an injury with ROC-AUC 0.829 (0.683 from pre-crash context alone), and KSI crashes with ROC-AUC 0.856; a next-day 1 km hotspot forecast reaches ROC-AUC 0.774 and PAI 3.6 at 5 % of the area, slightly above a historical map (0.770); next-hour regional crash counts are forecast with 20.6 % Poisson deviance explained versus 19.8 % for a seasonal baseline. An ablation shows that the fused weather and congestion inputs do not measurably improve the hourly regional forecast, which we report as a negative result. The speed layer scored 2,469 replayed crash reports with a median end-to-end latency of 2.4 s.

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
| **Chicago Traffic Crashes – Crashes** (Socrata `85ca-t3if`) | every police-reported crash: time, lat/lon, posted speed limit, control device, police weather, lighting, road surface, trafficway, alignment, road defect, collision type, cause, units, injuries by severity | 877,921 crashes 2018-01 … 2025-12 (35 of 48 columns) |
| **Chicago Traffic Tracker – Historical Congestion Estimates by Region** (`kf7e-cur8`) | CTA bus-GPS speed estimates for 29 rectangular regions every 10 min | 1,715,122 region-hours (aggregated server-side) + one raw week (28,710 readings) for streaming |
| **Open-Meteo historical weather (ERA5 reanalysis)** | hourly temperature, humidity, dew point, precipitation, rain, snowfall, snow depth, cloud, wind, gusts, WMO code, day/night at the Loop | 70,128 hours 2018–2025 |

2018 is used only to warm up lag features; the study period is 2019–2025 (758,969 crashes). Data are
downloaded by `scripts/download_data.py` (monthly/yearly chunks, retries with back-off, `.part` files renamed on
completion so interrupted runs resume, crash months verified against a server-side `count(*)`).

### 4.2 What could not be used as real data

The proposal also lists social-media incident reports (via Flume) and an operational database (via Sqoop). No
public, licence-compatible historical social-media feed exists for Chicago, so it is **not** part of any reported
result (it was not simulated); live police crash reports play the role of incident reports in the stream. There is
no source RDBMS, so Spark reads the exported files directly (the Sqoop role).

## 5. Data Quality (Veracity)

Of 877,921 crash records (2018–2025), 7,130 lack valid coordinates (0.8%), no duplicates were found, 1,987 lack injury fields, and 748,772 (85.3%) received a previous-hour bus speed (gaps in the Traffic Tracker feed and crashes outside its 29 regions). Within 2019–2025 (758,969 crashes): 49,728 have weather 'UNKNOWN', 40,439 lighting 'UNKNOWN', 2,398 an invalid speed limit and 54,589 an estimated date. Rules are listed in §6.3; all counts are produced by the HiveQL block `data_quality` (`results/eda/data_quality.csv`) and `results/cleaning_stats.json`.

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
congestion use explicit schemas. Result: 589 MB of CSV became 155 MB of Parquet (3.8× smaller) in 47 s; cleaning and fusion took 62 s.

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

## 7. Results

All results are on **real data**. Model metrics are on the **test year 2025**, which no model, threshold, imputation
statistic or seasonal profile saw during training.

### 7.1 Exploratory analytics (HiveQL, 2019–2025)

| Year | Crashes | Injury crashes | Injury share | KSI crashes | Deaths |
|---|---|---|---|---|---|
| 2019 | 117,764 | 16,315 | 13.9% | 2,113 | 108 |
| 2020 | 92,096 | 14,166 | 15.4% | 2,022 | 146 |
| 2021 | 108,767 | 16,331 | 15.1% | 2,187 | 165 |
| 2022 | 108,413 | 16,034 | 14.8% | 2,093 | 150 |
| 2023 | 110,754 | 16,767 | 15.2% | 2,035 | 151 |
| 2024 | 112,056 | 18,443 | 16.5% | 1,739 | 123 |
| 2025 | 109,119 | 17,903 | 16.4% | 1,573 | 93 |
| **Total** | **758,969** | **115,959** | **15.3%** | **13,762** | **936** |

![Figure 6. Monthly crashes and the hour × weekday profile.](docs/figures/temporal_patterns.png)

* **Time.** The 2020 dip is the COVID-19 lockdown. Crashes peak on weekday afternoons; the single busiest cell of
  the hour × weekday matrix is Friday 15:00 (10,145 crashes over 7 years).
* **Weather, exposure-adjusted.** Per hour of exposure the city has 12.2 crashes/h in dry weather, 14.2 in light
  rain, 14.1 in heavy rain (≥ 2.5 mm/h) and 13.3 in snow. Standardised on clock hour, the rate ratio is
  **1.15 for rain (95 % CI 1.14–1.16)** and **1.11 for snow (1.10–1.13)** relative to dry hours. Snow hours have a
  *lower* injury share (12.1 % vs 15.4 %), consistent with slower driving.
* **Congestion.** Crash rate per region-hour rises from 0.39 in the most-slowed decile of previous-hour bus speed
  (ratio < 0.93) to 0.48 around normal speeds and falls to 0.32 in the fastest-than-usual decile (mostly night).
  The curve mainly tracks traffic volume, i.e. exposure, and is not causal.
* **Severity factors.** Pedestrian crashes end in injury 88 % of the time and in KSI 17 %; crashes in darkness on
  lighted roads have a 1.75× higher KSI rate than in daylight; KSI per 1,000 crashes rises from 18.9 at 30 mph to
  25.8 at 35 mph and 36.1 at 40 mph.

![Figure 7. Exposure-adjusted weather rates, temperature, and congestion deciles.](docs/figures/conditions_weather_congestion.png)

![Figure 8. Injury share by lighting and collision type; KSI rate by speed limit.](docs/figures/severity_factors.png)

### 7.2 Hotspots

| Statistic | All crashes | KSI crashes |
|---|---|---|
| Global Moran's I (E[I] = −0.0015) | **0.552** (p ≤ 0.005) | **0.569** (p ≤ 0.005) |
| Gi* hot-spot cells (90 / 95 / 99 %) | 26 / 7 / 28 = **61** | 17 / 29 / 47 = **93** |
| Gi* cold-spot cells | 48 | 56 |
| Hot cells: share of area → share of crashes / KSI | 9.1 % → **22.0 % / 22.5 %** | |
| Busiest 5 % / 10 % / 20 % of cells hold | 17.2 % / 27.8 % / 45.5 % of crashes | |
| Emerging-hotspot trend (Mann–Kendall, 2019–2025) | 59 persistent, 1 intensifying, 1 diminishing | |

The all-crash hot spots form one large cluster over the Loop / River North / Near West Side and a second along
the West Side arterials (Cicero, Pulaski); KSI hot spots extend further into the West and South Sides, i.e. the
places where crashes are most frequent are not exactly the places where they are most deadly. The busiest cells:

| # | Cell | Main street | Crashes | KSI | Deaths | Gi* z |
|---|---|---|---|---|---|---|
| 1 | 28_27 | Michigan Ave | 8,919 | 113 | 9 | 9.5 |
| 2 | 27_26 | Wacker Dr | 8,318 | 126 | 10 | 14.1 |
| 3 | 28_26 | Ontario St | 7,927 | 119 | 3 | 11.1 |
| 4 | 27_27 | Michigan Ave | 6,542 | 92 | 4 | 12.0 |
| 5 | 26_26 | State St | 6,468 | 110 | 1 | 11.6 |
| 6 | 27_25 | Halsted St | 4,888 | 83 | 1 | 9.5 |
| 7 | 26_17 | Cicero Ave | 4,470 | 104 | 8 | 4.0 |

![Figure 9. Kernel density (h = 400 m) and Gi* hot/cold spots on the 1 km grid.](docs/figures/hotspot_maps.png)

**MapReduce cross-check.** The Hadoop-streaming job read all 878,017 raw lines (96 files), emitted 752,322
(cell, counts) records, the combiner reduced them to 50,578 before the shuffle, and the reducers produced 667
cells — **identical to Spark in 667 / 667 cells** (max difference 0). Wall time: Hadoop 46.7 s vs Spark 7.1 s for
the same aggregation (Spark reads the columnar bronze table; Hadoop parses CSV text in Python).

### 7.3 Model A — injury severity of a reported crash (test 2025: 107,752 crashes, 16.5 % injury)

| Model · features | ROC-AUC (95 % CI) | PR-AUC | F1 | Recall | Precision | Bal. acc. |
|---|---|---|---|---|---|---|
| Prior-rate baseline | 0.500 | 0.165 | 0.283 | 1.000 | 0.165 | 0.500 |
| Logistic regression · context | 0.683 (0.679–0.687) | 0.294 | 0.363 | 0.528 | 0.277 | 0.628 |
| Random forest · context | 0.681 (0.676–0.685) | 0.289 | 0.362 | 0.510 | 0.281 | 0.626 |
| GBT · context | 0.682 (0.678–0.687) | 0.292 | 0.362 | 0.547 | 0.271 | 0.628 |
| Logistic regression · full | 0.823 (0.820–0.826) | 0.561 | 0.515 | 0.527 | 0.504 | 0.712 |
| Random forest · full | 0.809 (0.805–0.812) | 0.494 | 0.490 | 0.558 | 0.436 | 0.708 |
| **GBT · full** | **0.829 (0.826–0.833)** | **0.570** | **0.522** | 0.557 | 0.491 | **0.721** |

KSI (1.45 % of 2025 crashes), full features: logistic regression ROC-AUC **0.856** (0.846–0.865), PR-AUC 0.102
(7× the base rate); GBT 0.839 (0.828–0.848), PR-AUC 0.098.

![Figure 10. Model A: ROC and PR curves (solid = full, dashed = context) and GBT feature importance.](docs/figures/severity_models.png)

The most important GBT inputs are first collision type, primary cause, region and trafficway type; with context
features only, region, trafficway type, traffic-control device and the intersection flag dominate.

### 7.4 Model B — next-day 1 km hotspot forecast (664 cells × 365 days of 2025; 30.9 % of cell-days have a crash)

| Model | ROC-AUC | PR-AUC | Hit rate @ top 1 % (PAI) | @ top 5 % (PAI) | @ top 10 % (PAI) |
|---|---|---|---|---|---|
| Baseline: historical cell rate | 0.770 | 0.576 | 6.7 % (6.67) | 17.3 % (3.45) | 28.0 % (2.80) |
| Baseline: last 28 days | 0.762 | 0.570 | 6.8 % (6.75) | 17.3 % (3.46) | 27.7 % (2.77) |
| Logistic regression | 0.772 | 0.583 | 6.8 % (6.80) | 17.7 % (3.54) | 28.2 % (2.82) |
| Random forest | 0.773 | 0.583 | 6.7 % (6.67) | 17.8 % (3.56) | 28.4 % (2.84) |
| **GBT** | **0.774** | **0.586** | 6.8 % (6.75) | **17.8 % (3.57)** | 28.3 % (2.83) |

Flagging the 5 % riskiest cells each day captures 17.8 % of the next day's crashes — 3.6× better than random
placement — but the static historical map already gets 17.3 %. GBT importance confirms it: the training-period
cell rate carries 52 % of the importance, followed by the 365-, 91- and 28-day lags.

### 7.5 Model C — next-hour crashes per region (29 regions × 8,760 h of 2025; mean 0.42 crashes per region-hour)

| Model | Deviance explained | MAE | RMSE | AUC (any crash) | Top-3 regions capture |
|---|---|---|---|---|---|
| Baseline: seasonal region × hour-of-week | 19.76 % | 0.483 | 0.681 | 0.738 | 18.7 % |
| Baseline: last-7-days rate | 6.72 % | 0.548 | 0.728 | 0.631 | 18.1 % |
| Poisson GLM | 20.48 % | 0.482 | 0.677 | 0.741 | 18.7 % |
| Random forest | 20.50 % | 0.483 | 0.678 | 0.742 | 18.8 % |
| **GBT (all sources)** | **20.60 %** | 0.483 | 0.677 | **0.743** | 18.7 % |
| GBT without weather | 20.60 % | 0.484 | 0.677 | 0.742 | 18.7 % |
| GBT without congestion | 20.59 % | 0.482 | 0.676 | 0.742 | 18.7 % |
| GBT without weather and congestion | 20.65 % | 0.481 | 0.676 | 0.742 | 18.8 % |

Every learned model beats both baselines, but only by ~0.8 points of deviance over the seasonal profile, and the
**fusion ablation is flat**: removing weather, congestion or both changes deviance explained by ≤ 0.05 points,
which is within noise. The top-3 regions (10.3 % of regions) capture 18.7 % of crashes each hour (PAI ≈ 1.8).

![Figure 11. Model B hit rates, Model C hourly profile, and the Model C comparison including the fusion ablation.](docs/figures/risk_models.png)

### 7.6 Speed layer (Kafka + Structured Streaming, replay of 2025-06-02 … 06-08)

| Measurement | Value |
|---|---|
| Events replayed (event-time order, 3,600× real time) | 28,980 = 26,511 bus-speed readings + 2,469 crash reports |
| End-to-end latency, Kafka timestamp → scored (p50 / p95 / max) | 2.4 s / 4.7 s / 5.0 s |
| Micro-batches (triage / zones), median duration | 37 / 38, 2.3 s / 2.8 s |
| Streamed vs batch P(injury), same records (n = 2,448) | max abs. difference 0.0e+00 (identical scores) |
| PRIORITY flags (2024 threshold) | 453 reports; injury share 48.3% vs 9.0% unflagged; recall 55.0% |
| Region-hour windows scored / Poisson anomaly alerts (p < 0.01) / HIGH next-hour | 4,721 / 12 / 74 |
| Streamed next-hour forecasts vs observed: deviance explained (seasonal baseline) | 22.1% (21.2%), n = 1,730 |

### 7.7 Scalability

| Workload | 1 core | 2 cores | 4 cores | Speed-up (4 vs 1) |
|---|---|---|---|---|
| ETL on 877,921 crashes (parse, clean, weather join, cell × day aggregation, write) | 4.4 s | 3.9 s | 4.0 s | 1.12× |
| Random-forest training, 200k rows, 50 trees | 32.1 s | 21.0 s | 15.5 s | 2.07× |

| ETL data volume (4 cores) | 0.25× | 0.5× | 1× | 2× | 4× |
|---|---|---|---|---|---|
| Rows | 218,406 | 438,845 | 877,921 | 1,755,842 | 3,511,684 |
| Wall time | 2.7 s | 3.2 s | 4.0 s | 4.9 s | 7.3 s |

Each configuration runs in a fresh `local[k]` session (best of two runs). The 1× ETL job is small (≈5 s) and dominated by fixed costs (JVM/session start-up, Parquet footers, planning), so adding cores helps only 1.12×. Weak scaling is good: 16× more data (0.25× → 4×) costs only 2.7× more time, and throughput rises from 81k to 479k rows/s. Random-forest training speeds up 2.07× from 1 to 4 cores; its time grows sub-linearly with rows (50k: 8 s, 400k: 23 s). Hadoop MapReduce took 46.7 s for the per-cell count that Spark computes in 7.1 s.

![Figure 12. Strong and weak scaling, and streaming micro-batch durations.](docs/figures/scaling_streaming.png)

### 7.8 Synthetic sanity check (not a result)

On SYNTHETIC data with five planted hotspots carrying 30 % of crashes, Gi* flagged 50 hot cells (3.9 % of the area)
holding 32.8 % of the crashes and recovered all five centres; Moran's I = 0.25 (p ≤ 0.005). This only verifies
that the pipeline finds known structure; synthetic numbers are never mixed with real results
(`results/synthetic_sanity/`).

![Figure 13. SYNTHETIC: planted vs detected hotspots.](docs/figures/synthetic_hotspots.png)

## 8. Results Reported in the Original Project

The original README (Team 12) described the architecture, objectives and stack and showed how to train an MLlib
random forest on "e.g. the US-Accidents dataset" (Severity ≥ 3 as high risk, random 80/20 split, ROC-AUC and F1
printed to the console). **It reported no numeric results**, and the original data, models and outputs were lost,
so there is nothing numeric to compare against. Differences in design: real Chicago injury labels instead of
US-Accidents delay severity; real bus-GPS speeds and crash reports replayed through Kafka instead of simulated
traffic/weather/social events; a forward-in-time split instead of a random split (random splits leak temporal
information and inflate scores); three tasks with baselines and an ablation instead of one classifier; Kafka KRaft
instead of ZooKeeper (removed in Kafka 4); no social-media signal (no real public source).

## 9. Discussion

1. **Location dominates risk.** Moran's I ≈ 0.55 and the stability of hot spots (59 of 61 persistent over seven
   years) mean that *where* is far more predictable than *when*. A static historical map is therefore a strong
   baseline for next-day hotspot forecasting, and gradient boosting improves it only slightly
   (ROC-AUC 0.770 → 0.774, PAI@5 % 3.45 → 3.57). For planning (engineering fixes, enforcement), the Gi*/KSI hot-spot
   map is the most useful product of the project.
2. **Severity depends on the collision, not on the conditions.** With pre-crash context only, all learners plateau
   at ROC-AUC ≈ 0.68; adding the report's collision type and cause lifts it to 0.83 (non-overlapping 95 % CIs). The
   simple logistic regression is within 0.006 of GBT, and is best for the rare KSI label. The real-time use is
   triage: in the replayed week, reports flagged PRIORITY had a much higher injury share than the rest (§7.6).
3. **Fusion helps explanation more than hourly forecasting.** Weather has a clear, exposure-adjusted effect
   (+15 % crashes per rainy hour, +11 % in snow) and congestion tracks exposure, but neither improves the
   region-hour forecast once the seasonal profile and recent counts are known. Hourly regional counts (μ ≈ 0.4)
   are dominated by Poisson noise; a 15 % effect during the ~8 % of hours that are wet changes the expected
   deviance very little; a single weather point and coarse congestion regions blur local effects; and the lag
   features already absorb part of the signal. We report this negative ablation rather than hide it: for hourly
   staffing a good seasonal profile is enough, while weather is best used as a city-wide alert multiplier.
4. **Big-data tooling.** The same aggregation gives identical answers in Hadoop MapReduce and Spark, with Spark
   several times faster; Spark's ETL scales sub-linearly with data volume (§7.7); the speed layer reuses the batch
   models, and streamed and batch scores of the same records agree (§7.6).

## 10. Limitations

* Police reports miss minor crashes; categories can be `UNKNOWN`; injury severity is assessed at the scene.
* No traffic-volume exposure per street, so maps show risk per area, not per vehicle-kilometre.
* One ERA5 grid point for the whole city; local showers are smoothed out.
* Bus-GPS speeds cover arterials with bus routes and ~85 % of crash hours; 29 coarse regions.
* Single 4-core machine: Hadoop standalone, Spark local mode, one Kafka broker; no cluster measurements.
* The streaming demo replays one historical week at 3,600× speed; it shows correctness and latency, not production
  load.
* No social-media signal (no public historical source).

## 11. Conclusion

A complete Lambda-style big-data pipeline was rebuilt and run end to end on real public data: resumable ingestion
of three sources, a Parquet/Hive data lake, Spark cleaning and fusion, a verified Hadoop MapReduce job, HiveQL
analytics, rigorous spatial statistics, three families of Spark MLlib risk models evaluated on an unseen future
year against sensible baselines, a Kafka + Structured Streaming speed layer, scaling measurements and interactive
dashboards. The strongest findings are that crash risk in Chicago is highly concentrated and persistent in space
(61 hot-spot cells = 9 % of the area hold 22 % of crashes), that rain raises the crash rate by about 15 %, and that
injury severity is predicted well (ROC-AUC 0.83) once the collision type is known — while the extra fused sources do
not improve hourly regional forecasts beyond a seasonal profile.

## 12. Future Work

* Snap crashes to the street network (network-constrained KDE, segment-level models).
* Add traffic-volume exposure to model risk per vehicle-kilometre.
* Use gridded/radar precipitation and live weather APIs.
* Add Chicago 311 citizen reports (signal outages, potholes) as the "social" incident stream.
* Deploy on a real cluster (YARN/Kubernetes) with a multi-broker Kafka and schema registry; add model monitoring,
  periodic retraining and Grafana dashboards over the alert tables.

## References

1. City of Chicago. *Traffic Crashes – Crashes*, Chicago Data Portal, dataset 85ca-t3if.
2. City of Chicago. *Chicago Traffic Tracker – Historical Congestion Estimates by Region 2018–2026*, dataset kf7e-cur8.
3. H. Hersbach et al. The ERA5 global reanalysis. *Q. J. R. Meteorol. Soc.* 146, 2020 (via the Open-Meteo historical API).
4. J. Dean, S. Ghemawat. MapReduce: simplified data processing on large clusters. OSDI, 2004.
5. M. Zaharia et al. Apache Spark: a unified engine for big data processing. *CACM* 59(11), 2016.
6. M. Armbrust et al. Structured Streaming: a declarative API for real-time applications in Apache Spark. SIGMOD, 2018.
7. J. Kreps, N. Narkhede, J. Rao. Kafka: a distributed messaging system for log processing. NetDB, 2011.
8. A. Thusoo et al. Hive – a warehousing solution over a map-reduce framework. VLDB, 2009.
9. N. Marz, J. Warren. *Big Data: Principles and best practices of scalable realtime data systems*. Manning, 2015.
10. A. Getis, J. K. Ord. The analysis of spatial association by use of distance statistics. *Geographical Analysis* 24(3), 1992.
11. P. A. P. Moran. Notes on continuous stochastic phenomena. *Biometrika* 37, 1950.
12. Y. Benjamini, Y. Hochberg. Controlling the false discovery rate. *JRSS-B* 57(1), 1995.
13. S. Chainey, L. Tompson, S. Uhlig. The utility of hotspot mapping for predicting spatial patterns of crime. *Security Journal* 21, 2008.
14. L. Breiman. Random forests. *Machine Learning* 45, 2001.
15. J. H. Friedman. Greedy function approximation: a gradient boosting machine. *Annals of Statistics* 29(5), 2001.
16. P. McCullagh, J. A. Nelder. *Generalized Linear Models*, 2nd ed. Chapman & Hall, 1989.
17. D. Lord, F. Mannering. The statistical analysis of crash-frequency data: a review. *Transportation Research Part A* 44(5), 2010.
18. A. Theofilatos, G. Yannis. A review of the effect of traffic and weather characteristics on road safety. *Accident Analysis & Prevention* 72, 2014.
