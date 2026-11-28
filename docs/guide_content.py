# Content of the project guide; executed by docs/build_guide_pdf.py (helpers and results are defined there).
# flake8: noqa
n_crash = CLN.get("rows", 0)
n_study = int(YS.crashes.sum()) if len(YS) else 0

# ================================================================== cover
story.append(Spacer(1, 2.6 * cm))
P("Urban Accident Risk Analytics", "title")
P("Multi-Source Big Data Fusion for Predictive Urban Mobility", "sub")
story.append(Spacer(1, 0.6 * cm))
P("<b>The Complete Project Guide</b><br/>Everything from start to end — explained in simple words and technically",
  "sub")
story.append(Spacer(1, 0.8 * cm))
FIGURE("guide_architecture.png", "The whole system on one page: three real data sources → Kafka / batch ingestion → "
       "Spark + Hive data lake (and a Hadoop MapReduce job) → Spark MLlib risk models → maps, dashboards and "
       "real-time alerts.", 16.4)
story.append(Spacer(1, 0.4 * cm))
P("Course 22AIE312 Big Data Analytics · Team 12 · Amrita Vishwa Vidyapeetham, Coimbatore<br/>"
  "Dodla Nithya Sai · M. Vishnu Vardhan · P. Sreekar Reddy · S. Beena Reddy", "sub")
story.append(Spacer(1, 0.3 * cm))
P("Code: github.com/vishnu868/urban-accident-risk-analytics-big-data", "sub")

# ================================================================== how to read
story.append(PageBreak())
P("How to read this guide", "h1")
P("Every topic is explained twice:")
SIMPLE("A plain-language explanation with everyday analogies. Read only the green boxes and you will understand what "
       "the project does, why, and what it found.")
TECH("The precise version: equations, data sizes, Spark settings, hyper-parameters and design decisions — what you "
     "need to defend the work in a viva, reproduce it, or extend it.")
NOTE("Orange boxes flag things that are easy to get wrong or that an examiner is likely to ask about.")
P("All numbers in this guide come from real runs on real public data (Chicago, 2018–2025) and are read "
  "automatically from the <font face='DVM'>results/</font> folder when the PDF is built. Synthetic data was used "
  "only as a clearly labelled sanity check (Chapter 13).")
P("Contents", "h2")
toc = TableOfContents()
toc.levelStyles = [S["toc1"]]
story.append(toc)

# ================================================================== 1. Big picture
H1("The Big Picture")
SIMPLE(["Cities record every traffic crash the police attend, buses report their GPS position every few seconds, "
        "and weather services log rain, snow and temperature every hour. Each source alone tells only part of the "
        "story. This project pours all three into one big-data system and asks three practical questions:",
        "<b>(A)</b> When a crash is reported, how likely is it that somebody is hurt? <b>(B)</b> Which one-kilometre "
        "squares of the city will have crashes tomorrow? <b>(C)</b> How many crashes should we expect in each part "
        "of the city in the next hour, given the weather and how fast traffic is moving right now?",
        "Think of it as a weather forecast, but for crashes: a map of risky places, a forecast of risky hours, and "
        "an alarm that rings when a district is having an unusually bad hour."])
TECH(["Lambda architecture on a single CPU machine: a <b>batch layer</b> (Spark 4.0.1 in local mode, Parquet data "
      "lake with bronze/silver/gold layers, Hive metastore, HiveQL analytics, a Hadoop 3.5 MapReduce job) and a "
      "<b>speed layer</b> (Kafka 4.2 in KRaft mode + Spark Structured Streaming) that scores live events with "
      "the models trained in the batch layer (Spark MLlib logistic regression, random forest, gradient-boosted "
      "trees, Poisson GLM).",
      f"Data: {n_crash:,} police-reported crashes (Chicago, 2018–2025; 2019–2025 = {n_study:,} used for analysis), "
      f"{ING.get('congestion_hourly_raw', {}).get('rows', 0):,} region-hours of CTA bus-GPS congestion estimates and "
      f"{ING.get('weather_hourly_raw', {}).get('rows', 0):,} hours of ERA5 reanalysis weather. Forward-in-time "
      "evaluation: train 2019–2023, validate 2024, test 2025."])
H2("What was built (one line each)")
TABLE([["Stage", "Script", "What it does"],
       ["Download", "scripts/download_data.py", "Resumable, verified download of the three real sources"],
       ["Ingest (bronze)", "src/ingest.py", "CSV → typed Parquet + Hive tables (schema-on-read)"],
       ["Clean + fuse (silver)", "src/clean_fuse.py", "veracity rules, 1 km grid, region join, weather + congestion fusion"],
       ["Panels (gold)", "src/build_panels.py", "region × hour and cell × day panels with lag features"],
       ["MapReduce", "src/mapreduce/*", "Hadoop-streaming hotspot counts, cross-checked against Spark"],
       ["HiveQL EDA", "hive/queries.sql, src/eda.py", "16 analytic queries (time, weather exposure, congestion, severity)"],
       ["Hotspots", "src/hotspots.py", "Moran's I, Getis-Ord Gi*, FDR, Mann-Kendall trends, kernel density"],
       ["Model A", "src/severity_model.py", "P(injury | crash): LogReg / RF / GBT, context vs full features"],
       ["Models B, C", "src/risk_forecast.py", "cell-day hotspot forecast; region-hour Poisson count forecast + ablation"],
       ["Streaming", "streaming/*.py", "Kafka replay of the 2025 test week, Structured Streaming triage + zone alerts"],
       ["Benchmark", "src/benchmark.py", "speed-up vs cores and data volume"],
       ["Dashboards", "src/dashboard.py", "Folium hotspot map + Plotly dashboard (HTML)"]],
      [3.2, 4.6, 8.8])

# ================================================================== 2. Problem & objectives
H1("Problem, Objectives and the 5 V's")
SIMPLE("Traffic data arrives fast, from many places, in different shapes, and some of it is wrong. Ordinary tools "
       "(a spreadsheet, a single database) cannot keep up with it or combine it quickly enough to warn anyone in "
       "time. We need tools built for large, fast, messy data — that is what 'Big Data' means here.")
P("<b>Problem statement.</b> Urban transport networks generate large volumes of heterogeneous, real-time data "
  "(traffic sensors/GPS, weather, incident reports). Traditional systems cannot process and fuse it fast enough to "
  "give timely, accurate accident-risk predictions.")
H2("Objectives (from the original proposal) and where each is met")
TABLE([["#", "Objective", "Where in this project"],
       ["1", "Design a Big Data architecture for real-time mobility analytics", "Lambda architecture, Ch. 4"],
       ["2", "Ingest streaming and batch data (Kafka, Flume, Sqoop)", "Kafka topics + Spark batch ingestion, Ch. 5 & 10"],
       ["3", "Preprocess large-scale data with Hadoop MapReduce and Spark", "clean_fuse.py, MapReduce job, Ch. 6"],
       ["4", "Build ML models that forecast accident (and congestion-linked) risk", "Models A, B, C, Ch. 8–9"],
       ["5", "Visualise risk hotspots and mobility patterns", "Folium map, Plotly dashboard, Ch. 7 & 11"],
       ["6", "Evaluate scalability, accuracy and performance", "metrics on 2025 + benchmark, Ch. 9–11"]],
      [0.8, 8.4, 7.4])
H2("The 5 V's, measured on our data")
TABLE([["V", "In this project"],
       ["Volume", f"{ING.get('raw_csv_MB', 0):.0f} MB raw CSV → {ING.get('bronze_parquet_MB', 0):.0f} MB Parquet; "
                  f"{n_crash:,} crashes, 1.7 M congestion region-hours, ~2 M-row gold panels"],
       ["Velocity", "bus-GPS speed estimates every 10 minutes for 29 regions; crash reports as they happen "
                    "(replayed through Kafka)"],
       ["Variety", "tabular police reports (35 fields, free-text categories), aggregated GPS speeds, gridded "
                   "reanalysis weather (JSON API), geographic bounding boxes"],
       ["Veracity", f"{CLN.get('rows', 0) - CLN.get('geo_valid', 0):,} crashes without valid coordinates, "
                    "'UNKNOWN' categories, estimated dates, malformed numbers ('2.0' in integer fields), missing "
                    "congestion hours — all handled by explicit rules (Ch. 6)"],
       ["Value", "hotspot maps, next-hour regional forecasts, injury triage scores and anomaly alerts"]],
      [2.4, 14.2])

# ================================================================== 3. Big-data background
H1("Big-Data Background You Need")
H2("3.1 Hadoop, HDFS and MapReduce")
SIMPLE("Imagine counting every crash in a city by hand. One person would take weeks. Give each of 100 helpers one "
       "pile of reports (map), have them sort their tallies by neighbourhood (shuffle), and let one helper per "
       "neighbourhood add up the tallies (reduce). That is MapReduce. HDFS is the shared filing cabinet that "
       "splits huge files into blocks spread over many machines.")
TECH(["A MapReduce job is two pure functions: map(k1, v1) → list(k2, v2) and reduce(k2, list(v2)) → list(v3). "
      "The framework partitions input into splits, runs mappers in parallel, optionally pre-aggregates with a "
      "<b>combiner</b>, then shuffles and sorts all pairs by key so each reducer sees one key's values together.",
      "Our job (Hadoop streaming, Python mapper/reducer) emits (cell_id, 1, injury, KSI) for every valid crash and "
      "sums per cell. Hadoop ran in <b>standalone mode</b> (LocalJobRunner on the local file system), which runs "
      "the real map → combine → shuffle/sort → reduce code paths without an HDFS cluster."])
FIGURE("guide_mapreduce.png", "The MapReduce hotspot-count job: splits → mappers → combiners → shuffle/sort → reducers.",
       15.5)
H2("3.2 Apache Spark")
SIMPLE("Spark is MapReduce's faster successor: instead of writing every intermediate result to disk, it keeps data "
       "in memory and plans the whole computation before running it — like a chef who reads the whole recipe "
       "first and then cooks several steps at once.")
TECH(["Spark represents data as distributed DataFrames; transformations are lazy and compiled by the Catalyst "
      "optimiser into a physical plan of stages separated by shuffles. We run <font face='DVM'>local[4]</font> "
      "(4 executor threads in one JVM, 6–8 GB driver memory, 16 shuffle partitions) — the same code runs "
      "unchanged on a YARN or Kubernetes cluster by changing the master URL.",
      "Key techniques used: broadcast joins (small weather/region tables shipped to every task), range "
      "(non-equi) joins for point-in-box region assignment, window functions with "
      "<font face='DVM'>rangeBetween</font> for lag features, Parquet columnar storage with year partitioning, "
      "and MLlib Pipelines."])
H2("3.3 Hive")
SIMPLE("Hive lets you ask questions of files in the data lake with ordinary SQL, as if they were database tables. "
       "It keeps a catalogue (the metastore) that remembers where each table's files are and what columns they "
       "have.")
TECH("We use Spark's built-in Hive support with an embedded Derby metastore. Every layer is registered as a table in "
     "database <font face='DVM'>urban_mobility</font> (the DDL is exported to <font face='DVM'>hive/schema.sql</font>). "
     "The 16 analytic queries in <font face='DVM'>hive/queries.sql</font> are HiveQL (CTEs, window "
     "<font face='DVM'>NTILE</font>, conditional aggregation) executed by Spark SQL.")
H2("3.4 Kafka and Spark Structured Streaming")
SIMPLE("Kafka is a conveyor belt for messages: producers put events on named belts (topics), and any number of "
       "consumers can read them at their own pace, without losing any. Structured Streaming treats that endless "
       "belt as a table that keeps growing, and re-runs our query on each new slice every few seconds.")
TECH(["Kafka 4.2 runs in <b>KRaft</b> mode (Raft-based metadata quorum, no ZooKeeper) with topics "
      "<font face='DVM'>crash_reports</font> and <font face='DVM'>traffic_speed</font> (3 partitions each). Spark "
      "reads them with the <font face='DVM'>spark-sql-kafka-0-10</font> source in micro-batches (trigger 5 s).",
      "Event-time processing: 1-hour tumbling windows on the event timestamp, a 30-minute <b>watermark</b> bounding "
      "how late data may arrive, update output mode, checkpoints for exactly-once file sinks, and "
      "<font face='DVM'>foreachBatch</font> to apply arbitrary batch code (model scoring, Poisson tests)."])
FIGURE("guide_streaming_windows.png", "Event-time windows and the watermark in the speed layer.", 15.5)
H2("3.5 Lambda architecture")
SIMPLE("Two kitchens: a slow kitchen cooks the full meal from all ingredients every night (batch layer), and a fast "
       "counter serves snacks immediately using the night kitchen's recipes (speed layer).")
TECH("Batch layer = immutable master data + recomputed views (Hive tables, hotspot statistics, trained models). "
     "Speed layer = low-latency incremental views over recent events. Serving layer = what users see "
     "(dashboards, alert tables). The two layers share feature definitions so a live score equals the batch score "
     "of the same record — we test exactly that (Ch. 10).")

# ================================================================== 4. Data
H1("The Data: Three Real Public Sources")
NOTE("The original README suggested 'e.g. US-Accidents'. That Kaggle dataset needs a login and its 'Severity' field "
     "measures traffic delay, not injuries. We chose an open, official city dataset that has true injury "
     "outcomes and can be fused with a real traffic-speed feed and real weather. The reasons are listed below.",
     "Dataset choice")
H2("4.1 Chicago Traffic Crashes – Crashes (City of Chicago, Socrata id 85ca-t3if)")
SIMPLE("Every crash attended by the Chicago Police Department since September 2017, with time, place, weather and "
       "road conditions as recorded by the officer, and how badly people were hurt.")
TECH(["One row per crash; we download 35 of its 48 columns month by month for 2018-01 … 2025-12 "
      f"({ING.get('crashes_raw', {}).get('rows', 0):,} rows) and check each month's row count against the server's "
      "count. Outcome fields: <font face='DVM'>injuries_total, injuries_fatal, injuries_incapacitating, "
      "most_severe_injury</font>. Context fields: posted speed limit, traffic-control device, weather, lighting, "
      "road surface, trafficway type, alignment, road defect, intersection flag, first collision type, primary "
      "cause, number of units, latitude/longitude.",
      "Why this dataset: (1) public, no login, licence-free; (2) real injury outcomes (KSI = killed or seriously "
      "injured is the standard road-safety metric); (3) precise coordinates for hotspot analysis; (4) Chicago also "
      "publishes a matching real-time traffic-speed feed, which makes the README's multi-source fusion real "
      "instead of simulated; (5) large enough to need big-data tooling (≈0.9 M rows, ~110 k per year)."])
H2("4.2 Chicago Traffic Tracker – Historical Congestion Estimates by Region (kf7e-cur8)")
SIMPLE("Chicago's buses report where they are every few seconds. From how fast buses move, the city estimates "
       "traffic speed in 29 regions every 10 minutes. Slow buses = congested streets.")
TECH("29 rectangular regions (bounding boxes), estimates every 10 min from March 2018; we aggregate server-side to "
     "region × hour (mean speed, total bus count, number of estimates) and also download one raw week "
     "(2025-06-02 … 06-08, 28,710 readings) to replay as a live stream. A crash is linked to its region by a "
     "point-in-box join and gets the region's speed in the <b>previous</b> hour, so the feature is known before "
     "the crash happens.")
H2("4.3 Open-Meteo historical weather (ERA5 reanalysis)")
SIMPLE("A weather 'diary' for every hour of every day at the city centre: temperature, rain, snow, wind, cloud.")
TECH("Hourly ERA5 reanalysis at 41.8781 N, −87.6298 E (the Loop), local time zone: temperature, relative humidity, "
     "dew point, precipitation, rain, snowfall, snow depth, cloud cover, wind speed and gusts, WMO weather code, "
     "day/night flag. We derive 3-hour precipitation/snow sums and wet / snowing / fog flags. Because police "
     "'weather_condition' is subjective and often 'UNKNOWN', the measured ERA5 variables provide an objective, "
     "complete second view of the weather — and, importantly, an <b>exposure</b> denominator (how many hours it "
     "rained), which crash records alone cannot give.")
H2("4.4 What the README promised that is not available as real data")
BUL(["<b>Social-media incident reports (Flume):</b> no public, licence-compatible historical feed exists for "
     "Chicago. We did not simulate one for the reported results. Live police crash reports play the role of "
     "incident reports in the stream.",
     "<b>Sqoop from an operational database:</b> there is no source RDBMS; batch ingestion reads the exported files "
     "directly with Spark (the same role).",
     "<b>A Hadoop cluster:</b> Hadoop runs in standalone mode and Spark in local mode on one 4-core machine — the "
     "jobs are cluster-ready but were measured on one node (Ch. 11)."])

# ================================================================== 5. Ingestion & data lake
H1("Ingestion and the Data Lake")
SIMPLE("We pour the downloaded files into a 'lake' in three stages, like water treatment: raw water (bronze), "
       "filtered water (silver) and bottled water ready to drink (gold). Each stage is stored in an efficient "
       "column format and catalogued so we can query it with SQL.")
FIGURE("guide_layers.png", "Data-lake layers, the jobs that produce them and their main tables.", 16.4)
TECH([f"<b>Download</b>: chunked (one file per month/year), retried with exponential back-off, written to "
      "<font face='DVM'>.part</font> and renamed only when complete — an interrupted run resumes where it stopped. "
      "Crash months are verified against a server-side <font face='DVM'>count(*)</font>.",
      f"<b>Bronze</b> (<font face='DVM'>ingest.py</font>): crashes are read <b>schema-on-read</b> (all strings) "
      "so no record is lost at ingestion, tagged with source / file / load time and partitioned by year; weather "
      "and congestion get explicit schemas. Result: "
      f"{ING.get('raw_csv_MB', 0):.0f} MB CSV → {ING.get('bronze_parquet_MB', 0):.0f} MB Parquet in "
      f"{ING.get('total_seconds', 0):.0f} s (Parquet's columnar compression ≈ "
      f"{ING.get('raw_csv_MB', 1) / max(ING.get('bronze_parquet_MB', 1), 1):.1f}× smaller)."])

# ================================================================== 6. Cleaning & fusion
H1("Cleaning, Veracity Rules and Multi-Source Fusion")
SIMPLE("Before analysing, we fix or flag bad records: crashes placed at latitude 0, speed limits of 99 mph, "
       "'UNKNOWN' weather, numbers written as text. Then we attach to every crash the weather of that hour and how "
       "fast buses were moving in that area the hour before.")
TECH(["<b>Rules</b> (all in Spark): de-duplicate on <font face='DVM'>crash_record_id</font>; parse timestamps; keep "
      "2018-01-01 … 2025-12-31; coordinates must fall in the Chicago box (41.64–42.03 N, 87.95–87.52 W) else "
      "<font face='DVM'>geo_valid = 0</font> (kept for non-spatial counts, excluded from maps/models); speed "
      "limits outside 5–70 mph → NULL; categories upper-cased, NULL → 'UNKNOWN'; blank Y/N flags → 0; numeric "
      "fields parsed with <font face='DVM'>try_cast</font> (ANSI-safe; '2.0' in an integer column is accepted).",
      "<b>Spatial keys</b>: grid cell row = ⌊(lat − 41.64)/0.009⌋, col = ⌊(lng + 87.95)/0.012⌋ "
      "(0.009° lat ≈ 1.00 km, 0.012° lng ≈ 0.99 km at 41.9 N). Region = the Traffic-Tracker box containing the "
      "point (broadcast range join; ties → lowest id).",
      "<b>Fusion</b>: weather joined on the crash hour (broadcast); congestion speed of the crash's region in the "
      "previous hour; typical speed = median for region × day-of-week × hour over 2019–2023 only (no test "
      "leakage); speed ratio = previous-hour speed / typical speed (&lt; 1 = slower than usual).",
      "<b>Labels</b>: injury = injuries_total &gt; 0; KSI = fatal + incapacitating &gt; 0."])
TABLE([["Quantity (silver layer)", "Value"],
       ["Crash records 2018–2025", f"{CLN.get('rows', 0):,}"],
       ["Duplicates removed", f"{CLN.get('raw_rows', 0) - CLN.get('after_dedup', 0):,}"],
       ["Valid coordinates (geo_valid)", f"{CLN.get('geo_valid', 0):,} ({pc(CLN.get('geo_valid', 0) / max(CLN.get('rows', 1), 1))})"],
       ["Matched to a congestion region", f"{CLN.get('with_region', 0):,}"],
       ["Weather attached", f"{CLN.get('with_weather', 0):,} (100%)"],
       ["Previous-hour bus speed attached", f"{CLN.get('with_congestion', 0):,} ({pc(CLN.get('with_congestion', 0) / max(CLN.get('rows', 1), 1))})"],
       ["Injury-crash rate / KSI rate", f"{pc(CLN.get('injury_rate'))} / {pc(CLN.get('ksi_rate'), 2)}"],
       ["Active 1 km cells", f"{CLN.get('cells', 0)}"],
       ["Spark wall time", f"{CLN.get('seconds', 0):.0f} s"]], [9, 7.6])
NOTE("Why the PREVIOUS hour's speed? A crash itself slows traffic. Using the same hour's speed would let the model "
     "'see' the crash's own effect — a form of leakage. A real-time system also only knows speeds up to now.")
H2("6.1 Gold panels")
TECH(["<b>region_hour_panel</b> (≈2.0 M rows): every region × every hour from 2018-04-08. Target y = crashes. "
      "Features: hour, day of week, month, weekend, US holiday, 12 weather variables, previous-hour speed, typical "
      "speed, ratio, missing-speed flag, buses, lagged crash counts (previous 1 h, 24 h, 7 days via "
      "<font face='DVM'>rangeBetween</font> windows over epoch seconds) and the training-period seasonal mean for "
      "region × hour-of-week.",
      "<b>cell_day_panel</b> (≈1.7 M rows): every grid cell with at least one 2019–2023 crash × every day "
      "2019–2025. Target: any crash that day. Features: crash counts in the previous 1, 7, 28, 91 and 365 days, "
      "crashes in the 8 neighbouring cells over 28 days (spatial lag), training-period cell rate and injury rate, "
      "calendar and daily weather (precipitation, snowfall, min/max temperature, max gust, snow depth, fog hours)."])
NOTE("Lag windows end one step BEFORE the target period (rangeBetween(−k, −1)), so every feature is known at "
     "forecast time.")
FIGURE("guide_splits.png", "Forward-in-time split used by every model.", 15.5)

# ================================================================== 7. Exploratory analytics & hotspots
H1("Exploratory Analytics and Hotspot Analysis")
SIMPLE("Before predicting anything we look: when do crashes happen, in what weather, where do they cluster, and is "
       "the clustering real or just chance? Hotspot statistics answer the last question with a proper test, "
       "the way a doctor checks whether a cluster of illnesses in one street is more than coincidence.")
H2("7.1 Time")
FIGURE("temporal_patterns.png", "Monthly crashes 2019–2025 (left) and the hour × weekday profile (right). The 2020 "
       "dip is the COVID-19 lockdown; the afternoon peak (15–18 h on weekdays) dominates.", 16.4)
if len(YS):
    TABLE([["Year", "Crashes", "Injury crashes", "Injury share", "KSI crashes", "Deaths"]] +
          [[int(r.year), f"{int(r.crashes):,}", f"{int(r.injury_crashes):,}", pc(r.injury_rate),
            f"{int(r.ksi_crashes):,}", int(r.fatalities)] for r in YS.itertuples()],
          [2.0, 2.8, 3.0, 2.8, 3.0, 3.0])
H2("7.2 Weather and congestion as exposure-adjusted rates")
SIMPLE("Counting crashes in the rain is misleading: it does not rain very often, so of course there are fewer "
       "rainy-day crashes. The fair question is: per hour of rain, how many crashes happen compared with per "
       "hour of dry weather? ERA5 gives us exactly how many hours were rainy.")
TECH(["Rate in weather state s: λ_s = (crashes during hours in state s) / (number of hours in state s). Because "
      "rain is not spread evenly over the day, we also compute a time-of-day-adjusted rate ratio "
      "(indirect standardisation): RR_adj = Σ_h C_rain,h / Σ_h H_rain,h · λ_dry,h, i.e. observed rainy-hour crashes "
      "divided by those expected if each rainy hour had the dry rate of the same clock hour.",
      "Congestion: region-hours are split into deciles of the previous-hour speed ratio (observed ÷ typical); "
      "the crash rate per region-hour is computed for each decile (HiveQL <font face='DVM'>NTILE(10)</font>)."])
if len(WE):
    TABLE([["ERA5 state", "Hours", "Crashes", "Crashes / hour", "Injury share"]] +
          [[r.state.replace("_", " "), f"{int(r.hours):,}", f"{int(r.crashes):,}", f"{r.crashes_per_hour:.2f}",
            pc(r.injury_share)] for r in WE.itertuples()], [3.6, 2.6, 3.2, 3.4, 3.8])
if EXTRA.get("rain_rr_adj"):
    P(f"Time-of-day-adjusted rate ratio, rain vs dry: <b>{EXTRA['rain_rr_adj']:.2f}</b>; snow vs dry: "
      f"<b>{EXTRA.get('snow_rr_adj', float('nan')):.2f}</b> (Section 7.2 method).")
FIGURE("conditions_weather_congestion.png", "Crash rate per hour of exposure by ERA5 weather state, by temperature "
       "band, and by decile of the CTA bus-GPS speed ratio.", 16.4)
NOTE("Temperature and congestion curves are confounded: hot hours are afternoon hours (more traffic), and the "
     "fastest-than-usual decile is mostly night-time with little traffic. These plots show association, not "
     "cause. The models in Ch. 8–9 control for hour, weekday and season at the same time.")
FIGURE("severity_factors.png", "What makes a crash serious: injury share by lighting and by first collision type, "
       "and KSI rate by posted speed limit.", 16.4)
H2("7.3 Spatial statistics")
FIGURE("guide_gi_concept.png", "Getis-Ord Gi* in one picture: compare each cell's neighbourhood total with what "
       "the city average would predict.", 12.5)
TECH(["<b>Global Moran's I</b> (is risk clustered at all?): I = (n / S₀) · Σ_i Σ_j w_ij z_i z_j / Σ_i z_i², with "
      "z = x − x̄, binary queen-contiguity weights w_ij (8 neighbours) and S₀ = Σ w_ij. E[I] = −1/(n−1). "
      "Significance by 199 random permutations of the counts.",
      "<b>Local Getis-Ord Gi*</b> (where?): for cell i with neighbourhood N_i (itself + queen neighbours, binary "
      "weights), Gi* = (Σ_{j∈N_i} x_j − x̄·|N_i|) / ( s·√[(n·|N_i| − |N_i|²)/(n − 1)] ), which is a z-score. "
      "p-values are two-sided normal and corrected with the <b>Benjamini–Hochberg</b> false-discovery rate across "
      "all cells; classes: hot/cold spot at 90 / 95 / 99 % confidence.",
      "<b>Emerging hotspots</b>: Mann–Kendall trend test (Kendall's τ of yearly counts vs year, 2019–2025); a hot "
      "spot is 'intensifying' (τ &gt; 0, p &lt; 0.05), 'diminishing' (τ &lt; 0, p &lt; 0.05) or 'persistent'.",
      "<b>Kernel density</b>: binned Gaussian KDE — all crash points counted on a 0.002° (~200 m) lattice and "
      "smoothed with a Gaussian kernel of bandwidth h = 400 m; f(x) = (1/nh²) Σ K((x − x_i)/h)."])
mi = HOT.get("morans_i", {})
if mi:
    TABLE([["Statistic", "All crashes", "KSI crashes"],
           ["Moran's I (E[I] ≈ 0)", f3(mi['crashes']['I']), f3(mi['ksi']['I'])],
           ["permutation p-value (199 perms)", f"≤ {mi['crashes']['p_perm']:.3f}", f"≤ {mi['ksi']['p_perm']:.3f}"],
           ["Gi* hot-spot cells (90/95/99 %)", str(sum(v for k, v in HOT['gi_classes'].items() if k.startswith('hot'))),
            str(sum(v for k, v in HOT['gi_ksi_classes'].items() if k.startswith('hot')))],
           ["Gi* cold-spot cells", str(sum(v for k, v in HOT['gi_classes'].items() if k.startswith('cold'))),
            str(sum(v for k, v in HOT['gi_ksi_classes'].items() if k.startswith('cold')))],
           ["Hot cells: share of area / of crashes / of KSI", f"{pc(HOT['hot_cells_area_share'])} / "
            f"{pc(HOT['hot_cells_share_of_crashes'])} / {pc(HOT['hot_cells_share_of_ksi'])}", ""],
           ["Busiest 5% / 10% of cells hold", f"{pc(HOT['concentration']['top5pct_cells_share'])} / "
            f"{pc(HOT['concentration']['top10pct_cells_share'])} of crashes", ""]], [7.2, 4.7, 4.7])
FIGURE("hotspot_maps.png", "Kernel density of all geocoded crashes 2019–2025 (left) and Gi* hot/cold spots with "
       "the 10 busiest cells numbered (right). Grey rectangles are the 29 Traffic-Tracker regions.", 16.4)
TOP = CSV("hotspots/top25_cells.csv")
if len(TOP):
    TABLE([["#", "Cell", "Main street", "Crashes", "KSI", "Deaths", "Gi* z", "Trend"]] +
          [[i + 1, r.cell_id, str(r.top_street).title(), f"{int(r.crashes):,}", int(r.ksi_crashes),
            int(r.fatalities), f"{r.gi_z:.1f}", r.hotspot_trend if isinstance(r.hotspot_trend, str) else ""]
           for i, r in enumerate(TOP.head(12).itertuples())], [0.7, 1.6, 3.8, 1.8, 1.3, 1.4, 1.5, 2.2])

# ================================================================== 8. Models: methods
H1("Machine-Learning Models: Methods")
SIMPLE(["We train three kinds of 'risk calculators', each answering one question:",
        "<b>A — severity:</b> given the details of a crash, how likely is an injury? (useful for dispatching "
        "ambulances first to the worst crashes)",
        "<b>B — where tomorrow:</b> which 1 km squares will have at least one crash tomorrow? (useful for "
        "placing patrols and planning engineering fixes)",
        "<b>C — how many next hour:</b> how many crashes will each district have in the next hour? (useful for "
        "real-time staffing and for spotting unusually bad hours)",
        "For each we also build a simple 'common-sense' baseline. A clever model is only worth using if it beats "
        "the simple rule."])
H2("8.1 The model families (all Spark MLlib)")
TECH(["<b>Logistic regression</b>: P(y = 1 | x) = σ(wᵀx + b), σ(t) = 1/(1 + e^(−t)); minimises weighted log-loss "
      "−Σ_i w_i[y_i log p_i + (1 − y_i) log(1 − p_i)] + λ‖w‖²; one-hot categorical features, standardised inputs.",
      "<b>Random forest</b>: B trees, each grown on a bootstrap subsample with a random subset (√p) of features at "
      "each split; prediction = average of the trees' class-probability estimates. Splits maximise Gini "
      "impurity reduction, Gini = 1 − Σ_k p_k².",
      "<b>Gradient-boosted trees (GBT)</b>: an additive model F_M(x) = Σ_m η·h_m(x) where each small tree h_m is "
      "fitted to the negative gradient of the loss at F_{m−1} (log-loss for classification, squared error for "
      "regression); learning rate η = 0.1, depth 6, 100–120 trees, 70–80 % row subsampling.",
      "<b>Poisson GLM</b> (model C): y ~ Poisson(μ), log μ = β₀ + βᵀx — the classical model for counts; one-hot "
      "region / hour / weekday / month plus standardised numeric features and log(seasonal mean) as an "
      "offset-like input."])
H2("8.2 Model A — crash severity (crash-level classification)")
TECH(["Rows: geocoded crashes with a known injury outcome, 2019–2025. Label: injury crash (and, separately, KSI).",
      "Feature set <b>context</b> (knowable before the crash): hour, weekday, month, weekend, speed limit, ERA5 "
      "temperature / humidity / precipitation (1 h and 3 h) / snowfall / snow depth / wind / day-night, "
      "previous-hour bus speed and ratio, latitude, longitude, intersection and work-zone flags, police weather, "
      "lighting, road surface, traffic-control device, trafficway type, alignment, road defect, congestion region.",
      "Feature set <b>full</b> = context + crash characteristics known when the report arrives: first collision "
      "type, primary contributory cause, hit-and-run, number of units — used for real-time triage.",
      "Class imbalance: balanced weights w₊ = 0.5/p, w₋ = 0.5/(1 − p) (p = training positive rate). Missing "
      "numerics: median imputation (fitted on training data only). Categories: StringIndexer with an 'unseen' "
      "bucket. The F1-optimal threshold is chosen on 2024 and frozen for 2025.",
      "Baseline: predict the training base rate for everyone (ROC-AUC 0.5)."])
H2("8.3 Model B — cell-day hotspot forecasting")
TECH(["Target: any crash in the cell on day d. Baselines: (i) the <b>static hotspot map</b> — each cell's 2019–2023 "
      "crash rate (what a planner would use from a historical heat map); (ii) <b>last 28 days</b> count.",
      "Metrics: ROC-AUC, PR-AUC and the hotspot-policing metrics: each day flag the top k % of cells; "
      "<b>hit rate</b> = share of that day's crashes inside flagged cells; <b>PAI</b> (Predictive Accuracy "
      "Index, Chainey et al. 2008) = hit rate / area share = hit rate / k. PAI = 1 is no better than random "
      "placement."])
EQ("PAI = (n_flagged / N) / (a_flagged / A)")
H2("8.4 Model C — region-hour count forecasting and the fusion ablation")
TECH(["Target: crashes in region r during hour t (mean ≈ 0.42). Baselines: seasonal mean of region × hour-of-week "
      "(2019–2023) and the last-7-days hourly rate. Models: Poisson GLM, random-forest and GBT regressors.",
      "Metric: mean Poisson deviance D = (2/n) Σ [y log(y/μ) − (y − μ)] and <b>deviance explained</b> "
      "1 − D_model / D_null (D_null uses the test-set mean, a strong reference); MAE; RMSE; ROC-AUC of μ for "
      "'any crash'; and the share of crashes captured when the 3 highest-risk regions (of 29) are flagged each "
      "hour.",
      "<b>Ablation</b>: GBT retrained without weather, without congestion, and without both. The drop in "
      "deviance explained measures what each fused source adds — the core claim of a multi-source system."])
NOTE("Never evaluate on a random split here: neighbouring hours and days are strongly correlated, so a random split "
     "leaks information and inflates scores. All three tasks train on 2019–2023, select on 2024 and report 2025.")

# ================================================================== 9. Results of the models
H1("Results: How Good Are the Risk Models?")
SIMPLE("All scores below are for 2025 — a whole year the models never saw while being built. Think of it as the "
       "final exam taken after studying 2019–2023 and doing a mock exam on 2024.")
H2("9.1 Model A — injury severity of a reported crash")
if SEV:
    rows = [["Model · features", "ROC-AUC (95% CI)", "PR-AUC", "F1", "Recall", "Precision", "Bal. acc."]]
    order = ["prior_baseline"] + [f"{m}__{fs}" for fs in ("context", "full")
                                  for m in ("logistic_regression", "random_forest", "gbt")]
    for k in order:
        if k not in SEV["results"]:
            continue
        r = SEV["results"][k]
        t, ci = r["test"], r.get("test_roc_auc_ci95")
        auc = f3(t["roc_auc"]) + (f" ({ci[0]:.3f}–{ci[1]:.3f})" if ci else "")
        rows.append([k.replace("__", " · ").replace("_", " "), auc, f3(t["pr_auc"]), f3(t["f1"]), f3(t["recall"]),
                     f3(t["precision"]), f3(t["balanced_accuracy"])])
    TABLE(rows, [4.2, 3.3, 1.8, 1.4, 1.5, 2.0, 2.4])
    P(f"Test year 2025: {SEV['rows']['test']:,} crashes, injury base rate {pc(SEV['positive_rate']['test'])} "
      f"(training {pc(SEV['positive_rate']['train'])}). PR-AUC of a random ranking equals the base rate. "
      "Thresholds were fixed on 2024.")
FIGURE("severity_models.png", "Model A on 2025: ROC and precision-recall curves (solid = full features, dashed = "
       "context only) and GBT feature importance.", 16.4)
if KSI:
    rows = [["KSI model (full features)", "ROC-AUC", "PR-AUC", "Recall @ 2024 threshold"]]
    for k, r in KSI["results"].items():
        rows.append([k.replace("__", " · ").replace("_", " "), f3(r["test"]["roc_auc"]), f3(r["test"]["pr_auc"]),
                     f3(r["test"]["recall"])])
    TABLE(rows, [7, 3, 3, 3.6])
    P(f"KSI (killed or seriously injured) is rarer: {pc(KSI['positive_rate']['test'], 2)} of 2025 crashes.")
H2("9.2 Model B — which 1 km cells will have a crash tomorrow")
if CD:
    rows = [["Model", "ROC-AUC", "PR-AUC", "hit@1% (PAI)", "hit@5% (PAI)", "hit@10% (PAI)"]]
    for k, r in CD["results"].items():
        h = r["test_hotspot"]
        rows.append([k.replace("_", " "), f3(r["test"]["roc_auc"]), f3(r["test"]["pr_auc"])] +
                    [f"{pc(h[q]['hit_rate'])} ({h[q]['pai']:.2f})" for q in ("top1pct", "top5pct", "top10pct")])
    TABLE(rows, [3.8, 2.0, 1.8, 3.0, 3.0, 3.0])
    P(f"{CD['n_cells']} cells × 365 days of 2025; a cell has ≥ 1 crash on "
      f"{pc(CD['results']['gbt']['test']['positive_rate'])} of cell-days.")
H2("9.3 Model C — crashes per region in the next hour")
if RH:
    rows = [["Model", "Deviance explained", "MAE", "RMSE", "AUC (any crash)", "Top-3 regions capture"]]
    for k, r in RH["results"].items():
        t = r["test"]
        cap = list(r["test_top3_regions_capture"].values())[0]["hit_rate"]
        rows.append([k.replace("_", " "), pc(t["deviance_explained"]), f3(t["mae"]), f3(t["rmse"]),
                     f3(t.get("auc_any_crash")), pc(cap)])
    TABLE(rows, [5.2, 2.6, 1.6, 1.6, 2.4, 3.2], bold_rows=())
FIGURE("risk_models.png", "Models B and C on 2025: hit rate of the flagged top-k% cells, the hourly profile of "
       "observed vs forecast crashes, and the deviance explained by every model, baseline and fusion ablation.", 16.4)
if RH and "gbt" in RH["results"]:
    g = RH["results"]["gbt"]["test"]["deviance_explained"]
    abl = {k: RH["results"][k]["test"]["deviance_explained"] for k in
           ("gbt_no_weather", "gbt_no_congestion", "gbt_no_weather_no_congestion") if k in RH["results"]}
    SIMPLE("The 'ablation' rows answer the key question of a multi-source system: does adding weather and traffic "
           "speed actually help? We remove one source at a time and see how much worse the forecast gets.")
    TECH([f"GBT with all sources explains {pc(g, 2)} of the Poisson deviance in 2025. Without weather: "
          f"{pc(abl.get('gbt_no_weather'), 2)}; without congestion: {pc(abl.get('gbt_no_congestion'), 2)}; "
          f"without both: {pc(abl.get('gbt_no_weather_no_congestion'), 2)}.",
          "Deviance explained is measured against the 2025 mean, so a model must beat a forecaster that already "
          "knows next year's average — a deliberately strict reference."])

# ================================================================== 10. Streaming
H1("The Real-Time Layer: Kafka + Structured Streaming")
SIMPLE(["To show the system working 'live', we replay one real week of 2025 (2 – 8 June) as if it were happening "
        "now: every 10-minute bus-speed reading and every police crash report is sent to Kafka in time order, "
        "sped up so that one hour of real time passes in one second.",
        "Spark listens to Kafka and does two jobs at once: it gives every new crash report an injury-risk score "
        "(so the most serious crashes could be dispatched first), and every hour it forecasts each district's "
        "crashes for the next hour and raises an alarm if the current hour is far worse than forecast."])
TECH(["<b>Producer</b> (<font face='DVM'>streaming/producer.py</font>): reads the held-out events, removes outcome "
      "fields (injuries) from crash reports, sorts by event time and sends JSON to topics "
      "<font face='DVM'>crash_reports</font> / <font face='DVM'>traffic_speed</font> at a configurable speed-up.",
      "<b>Triage query</b>: Kafka source → JSON parse → stream-static joins (region boxes, hourly weather, "
      "previous-hour speed, typical speed) → the saved MLlib <font face='DVM'>PipelineModel</font> (GBT, full "
      "features) → P(injury) and a PRIORITY flag at the 2024 threshold → Parquet sink with checkpoint.",
      "<b>Zone query</b>: union of both streams → 1-hour event-time windows per region, watermark 30 min, update "
      "mode → <font face='DVM'>foreachBatch</font>: live mean bus speed, crash count, next-hour expectation μ from "
      "the region-hour GBT (live speed as its congestion input), and a Poisson tail test "
      "p = P(N ≥ k | μ) of the observed count k against the forecast made an hour earlier; p &lt; 0.01 → anomaly.",
      "Correctness check: the streamed P(injury) of each report is compared with the batch-layer score of the same "
      "record (they must agree), and the streamed next-hour forecasts are scored against what actually happened."])
EQ("p_anomaly = P(N ≥ k | μ) = 1 − Σ_{j=0}^{k−1} e^(−μ) μ^j / j!")
if ST:
    lat = ST.get("latency_s", {})
    ba = ST.get("batch_agreement", {})
    tq = ST.get("triage_quality", {})
    zf, zb = ST.get("zone_forecast_vs_observed") or {}, ST.get("zone_seasonal_baseline") or {}
    TABLE([["Speed-layer measurement (replay of 2025-06-02 … 06-08)", "Value"],
           ["Source / speed-up", f"{ST['source']} / {ST['speedup']:.0f}× real time"],
           ["Crash reports scored / flagged PRIORITY", f"{ST['crash_reports_scored']:,} / {ST['priority_flagged']:,}"],
           ["End-to-end latency (Kafka timestamp → scored) p50 / p95",
            f"{lat.get('p50', float('nan')):.1f} s / {lat.get('p95', float('nan')):.1f} s"],
           ["Stream vs batch P(injury): max |difference|", f"{ba.get('max_abs_diff', float('nan')):.2e} (n = {ba.get('n', 0):,})"],
           ["Injury share among PRIORITY / non-priority reports",
            f"{pc(tq.get('injury_rate_flagged'))} / {pc(tq.get('injury_rate_not_flagged'))}"],
           ["Region-hour windows / anomaly alerts / HIGH next-hour", f"{ST['region_windows']:,} / {ST['anomaly_alerts']} / "
            f"{ST['high_risk_next_hour']}"],
           ["Streamed forecasts: deviance explained (seasonal baseline)",
            f"{pc(zf.get('deviance_explained'))} ({pc(zb.get('deviance_explained'))})"]], [10.5, 6.1])
    mb = ST.get("micro_batches", {})
    if mb:
        TABLE([["Query", "Micro-batches", "Rows", "Median batch time", "Peak rows/s"]] +
              [[q, v["batches"], f"{v['rows']:,}", f"{v['median_duration_ms'] / 1000:.2f} s",
                f"{v['max_processed_rows_per_s']:,.0f}"] for q, v in mb.items()], [3, 3, 3, 3.6, 4])
NOTE("Latency here is measured on one laptop-class machine with a 5-second trigger, so most of it is the trigger "
     "interval itself. The point is the architecture (event-time windows, watermark, exactly-once sinks, the same "
     "model in batch and stream), not a production SLA.")

# ================================================================== 11. Scalability & dashboards
H1("Scalability, Performance and Dashboards")
SIMPLE("Does the system get faster with more processor cores, and does it slow down gracefully when there is more "
       "data? We time the same jobs with 1, 2 and 4 cores and with 0.25× … 4× the data.")
if BM:
    b = pd.DataFrame(BM["runs"])
    rows = [["Workload", "Cores", "Data scale", "Rows", "Time (s)", "Rows / s"]]
    for r in b.itertuples():
        rows.append(["ETL (clean+join+aggregate+write)" if r.work == "etl" else "RF training (50 trees)", r.cores,
                     f"{r.scale:g}" + ("×" if r.work == "etl" else " rows"), f"{r.rows:,}", f"{r.seconds:.1f}",
                     f"{r.throughput_rows_per_s:,.0f}"])
    TABLE(rows, [5.4, 1.3, 2.4, 2.6, 2.0, 2.9])
FIGURE("scaling_streaming.png", "Strong scaling with cores, weak scaling with data volume, and streaming "
       "micro-batch durations.", 16.4)
TECH(["Strong scaling (fixed data, more cores) is bounded by Amdahl's law: S(k) = 1 / ((1 − f) + f/k) for a "
      "parallel fraction f. JVM start-up, Parquet footer reads and the single-threaded driver are the serial part.",
      f"MapReduce vs Spark on the same per-cell counting task: Hadoop streaming {MR.get('seconds', float('nan')):.0f} s "
      f"vs Spark {MR.get('spark_seconds', float('nan')):.0f} s, with identical results in "
      f"{MR.get('cells_identical', 0)}/{MR.get('cells', 0)} cells. The combiner cut shuffled records from "
      f"{MR.get('counters', {}).get('Map output records', 0):,} to "
      f"{MR.get('counters', {}).get('Combine output records', 0):,}."])
H2("Dashboards")
BUL(["<font face='DVM'>results/dashboard/hotspot_map.html</font> — Leaflet map (Folium): Gi* hot/cold cells with "
     "tooltips (z-score, crashes, KSI, main street, trend), KSI hot spots, heat map, 2025 forecast risk per cell, "
     "the 29 congestion regions with 2025 observed vs forecast crashes, and the top-25 cells. Layers can be "
     "switched on and off.",
     "<font face='DVM'>results/dashboard/risk_dashboard.html</font> — single self-contained Plotly page: KPI "
     "tiles, yearly trend, hour × weekday heat map, exposure-adjusted weather rates, congestion deciles, model "
     "comparisons per task, the region-hour forecast vs observed and the streaming anomaly timeline."])
