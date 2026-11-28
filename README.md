# Urban Accident Risk Analytics: Multi-Source Big Data Fusion for Predictive Urban Mobility

**A Lambda-architecture big-data pipeline that fuses police crash records, live bus-GPS traffic speeds and hourly weather. It uses Spark (batch + Structured Streaming), Hive, Hadoop MapReduce and Kafka to produce crash hotspot maps, injury-risk scores and next-hour accident-risk forecasts for smart-city planning.**

*Course: 22AIE312 Big Data Analytics · Domain: Smart City Urban Mobility Analytics*

Everything is built and evaluated on **real public data from Chicago (2018–2025)**: 877,921 police-reported crashes, 1.7 million region-hours of CTA bus-GPS congestion estimates and 70,128 hours of ERA5 weather. A synthetic generator with planted hotspots is used only as a clearly labelled sanity check. Full results and discussion are in **[REPORT.md](REPORT.md)**; the whole project is explained step by step, in simple words and technically, in **[docs/Project_Guide.pdf](docs/Project_Guide.pdf)**.

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources[Real data sources]
        A1[Chicago Traffic Crashes<br/>878k police reports]
        A2[CTA Traffic Tracker<br/>bus-GPS speeds, 29 regions, 10 min]
        A3[Open-Meteo ERA5<br/>hourly weather]
    end
    A1 & A2 & A3 --> I[Batch ingest<br/>Spark, schema-on-read]
    A1 -. replay 2025 week .-> K[Kafka 4.2 KRaft<br/>crash_reports · traffic_speed]
    A2 -. replay .-> K
    I --> B[(Bronze Parquet<br/>+ Hive metastore)]
    B --> S[Spark: clean · fuse<br/>grid · region · weather · prev-hour speed]
    S --> SV[(Silver)] --> G[(Gold panels<br/>region×hour · cell×day)]
    B --> MR[Hadoop MapReduce<br/>cell counts]
    SV --> HQ[HiveQL analytics<br/>+ hotspots: Moran's I, Gi*, KDE]
    G --> ML[Spark MLlib<br/>A severity · B cell-day · C region-hour]
    K --> SS[Spark Structured Streaming<br/>windows · watermark]
    ML -- models --> SS
    SS --> R[Injury triage scores<br/>zone risk + Poisson anomaly alerts]
    HQ & ML --> D[Folium hotspot map<br/>Plotly dashboard]
```

| Layer | Tools used here |
|---|---|
| Ingestion | Spark batch ingestion (Sqoop role), Apache Kafka 4.2 in KRaft mode |
| Storage | Parquet data lake (bronze / silver / gold), Hive metastore + HiveQL |
| Batch processing | Apache Spark 4.0.1 (local mode), Hadoop 3.5 MapReduce (streaming, standalone mode) |
| Stream processing | Spark Structured Streaming (event-time windows, watermark, `foreachBatch`) |
| Machine learning | Spark MLlib: logistic regression, random forest, GBT, Poisson GLM |
| Spatial statistics | Moran's I, Getis-Ord Gi* (FDR), Mann-Kendall emerging hotspots, kernel density |
| Visualisation | Folium (Leaflet) hotspot map, Plotly dashboard, Matplotlib figures |

## Dataset

| Source | Content | Used |
|---|---|---|
| [Chicago Traffic Crashes – Crashes](https://data.cityofchicago.org/d/85ca-t3if) | every police-reported crash: time, location, speed limit, police weather, lighting, road surface, collision type, cause, injuries | 877,921 crashes, 2018-01 … 2025-12 (full data, no subset) |
| [Chicago Traffic Tracker – Congestion by Region](https://data.cityofchicago.org/d/kf7e-cur8) | CTA bus-GPS speed estimates, 29 regions, every 10 min | 1.72 M region-hours + one raw week for the stream replay |
| [Open-Meteo historical weather (ERA5)](https://open-meteo.com/en/docs/historical-weather-api) | hourly temperature, precipitation, snow, wind, cloud, … | 70,128 hours |

**Why Chicago and not US-Accidents?** It is public without a login, records real injury outcomes (US-Accidents' `Severity` measures traffic delay), has precise coordinates, and Chicago publishes a matching real-time traffic-speed feed, so the multi-source fusion uses real data instead of simulated events. Social-media incident reports from the original proposal have no public historical source and are not used.

## Results (test year 2025, never seen in training)

**Hotspots (2019–2025).** Crash risk is strongly clustered (Moran's I = 0.55, p ≤ 0.005). 61 Getis-Ord Gi\* hot-spot cells — 9 % of the 1 km grid — hold **22 % of all crashes** and 22.5 % of KSI crashes; 59 of them are persistent over all seven years (Loop, River North, Near West Side, West Side arterials). Hadoop MapReduce and Spark give **identical per-cell counts (667/667 cells)**.

**Weather (exposure-adjusted).** Standardised on clock hour, the crash rate per hour is **×1.15 in rain (95 % CI 1.14–1.16)** and ×1.11 in snow compared with dry hours.

| Task (test year 2025) | Best model | Score | Baseline |
|---|---|---|---|
| A · P(injury) of a reported crash, pre-crash context only | GBT / LogReg | ROC-AUC **0.683** (95 % CI 0.679–0.687) | prior rate 0.500 |
| A · P(injury), with collision type & cause from the report | GBT | ROC-AUC **0.829** (0.826–0.833), PR-AUC 0.570 | prior rate 0.500 / PR 0.165 |
| A · P(killed or seriously injured) | Logistic regression | ROC-AUC **0.856**, PR-AUC 0.102 (base rate 1.4 %) | 0.500 |
| B · crash tomorrow in a 1 km cell | GBT | ROC-AUC **0.774**, top-5 % cells catch **17.8 %** of crashes (PAI 3.57) | historical map 0.770 / 17.3 % |
| C · crashes per region in the next hour | GBT | **20.6 %** Poisson deviance explained, AUC 0.743 | seasonal profile 19.8 % |
| C · fusion ablation (GBT without weather / congestion / both) | – | 20.60 / 20.59 / 20.65 % | no measurable gain from fusion |

**Speed layer (Kafka → Structured Streaming, real 2025-06-02…08 week replayed at 3,600×).** 2,469 crash reports and 26,511 bus-speed readings; median end-to-end latency **2.4 s** (p95 4.7 s); streamed P(injury) **identical to batch scoring for all 2,448 matched reports**; PRIORITY-flagged reports had a 48 % injury share vs 9 % for the rest; 12 Poisson anomaly alerts.

The honest headline: *where* crashes happen is very predictable and stable, *how severe* is predictable once the collision type is known, and the fused weather/congestion signals explain risk city-wide but do not improve hour-by-hour regional forecasts beyond a seasonal profile. See [REPORT.md](REPORT.md) for every table, figure and caveat.

![Hotspots](docs/figures/hotspot_maps.png)

## Project Structure

```
├── scripts/
│   ├── download_data.py        # real data: crashes, congestion, weather (resumable, verified)
│   ├── setup_tools.sh          # Hadoop 3.5 + Kafka 4.2 into tools/
│   ├── kafka.sh                # single-node Kafka (KRaft) start/stop
│   ├── make_synthetic.py       # SYNTHETIC sanity-check data (planted hotspots)
│   ├── report_numbers.py       # derived numbers (exposure-adjusted weather rate ratios)
│   ├── make_figures.py, make_guide_figures.py
│   └── run_all.sh              # reproduces every number in REPORT.md
├── src/
│   ├── config.py               # paths, study period, 1 km grid, Spark session (local + Hive)
│   ├── ingest.py               # raw CSV -> bronze Parquet + Hive tables
│   ├── clean_fuse.py           # cleaning + weather/congestion fusion -> silver
│   ├── build_panels.py         # region-hour and cell-day panels -> gold
│   ├── mapreduce/              # Hadoop-streaming mapper/reducer + runner (cross-checked vs Spark)
│   ├── eda.py                  # runs hive/queries.sql (HiveQL analytics)
│   ├── hotspots.py             # Moran's I, Gi*, FDR, emerging hotspots, KDE
│   ├── severity_model.py       # Model A: P(injury | crash)
│   ├── risk_forecast.py        # Models B (cell-day) and C (region-hour) + fusion ablation
│   ├── metrics.py              # ROC/PR, bootstrap CI, Poisson deviance, hit rate, PAI
│   ├── benchmark.py            # scaling with cores and data volume
│   ├── dashboard.py            # Folium map + Plotly dashboard
│   └── export_hive_ddl.py      # metastore DDL -> hive/schema.sql
├── streaming/
│   ├── producer.py             # replays real 2025 events into Kafka (or JSON files)
│   ├── realtime_risk.py        # Structured Streaming: triage + zone risk / anomaly alerts
│   └── run_demo.py             # end-to-end replay + evaluation
├── hive/                       # schema.sql (exported DDL), queries.sql (HiveQL analytics)
├── tests/test_pipeline.py      # pytest
├── results/                    # metrics, tables, trained MLlib models, dashboards
├── docs/                       # Project_Guide.pdf, figures
├── docker-compose.yml          # optional containerised Kafka broker
└── REPORT.md
```

## Getting Started

Requirements: Python 3.10–3.13, Java 17 or 21, ~4 CPU cores, 8–16 GB RAM, ~3 GB disk.

```bash
pip install -r requirements.txt
bash scripts/run_all.sh                      # everything below, in order (~1.5–3 h on 4 cores)
```

Step by step:

```bash
python scripts/download_data.py              # ~600 MB into data/raw (resumable)
bash scripts/setup_tools.sh                  # Hadoop + Kafka into tools/

python src/ingest.py                         # bronze + Hive tables
python src/clean_fuse.py                     # silver (cleaning + fusion)
python src/build_panels.py                   # gold panels
python src/mapreduce/run_mapreduce.py        # Hadoop MapReduce job + Spark cross-check
python src/eda.py                            # HiveQL analytics
python src/hotspots.py                       # spatial statistics
python src/severity_model.py                 # Model A
python src/risk_forecast.py --task cell_day  # Model B
python src/risk_forecast.py --task region_hour   # Model C + fusion ablation

bash scripts/kafka.sh start                  # or: docker compose up -d
python streaming/run_demo.py --source kafka --speedup 3600

python src/benchmark.py && python src/dashboard.py && python scripts/make_figures.py
```

Open `results/dashboard/risk_dashboard.html` (self-contained) and `results/dashboard/hotspot_map.html` (needs internet for map tiles).

Quick sanity check without downloading anything: `bash scripts/run_all.sh synthetic` (writes only to `results/synthetic_sanity/`). Tests: `pytest -q` (`-m "not spark"` for the fast subset).

## Team

Team 12 · Amrita Vishwa Vidyapeetham, Coimbatore

- Dodla Nithya Sai
- M. Vishnu Vardhan
- P. Sreekar Reddy
- S. Beena Reddy
