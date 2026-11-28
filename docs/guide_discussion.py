# Discussion, limitations and future work; executed by docs/build_guide_pdf.py after guide_content.py.
# flake8: noqa
H1("Discussion: What the Results Mean")
_sev = SEV.get("results", {}) if SEV else {}
_rh = RH.get("results", {}) if RH else {}
_cd = CD.get("results", {}) if CD else {}


def _g(d, *keys):
    for k in keys:
        d = d.get(k, {}) if isinstance(d, dict) else {}
    return d if d != {} else float("nan")


SIMPLE(["<b>Where crashes happen is very predictable; exactly when is much less so.</b> A handful of places (the Loop, "
        "Michigan Avenue, the big arterials such as Western, Pulaski and Cicero) produce a large share of all crashes "
        "year after year. That is why a simple map of past crashes is already a strong forecast, and why our models "
        "beat it only by a small margin.",
        "<b>How badly people are hurt depends mostly on what kind of collision it is.</b> A crash involving a "
        "pedestrian ends in injury almost nine times out of ten. Knowing only the place, time and weather, the best "
        "model reaches a ROC-AUC of about 0.68; once the report says what kind of collision it was, about 0.83.",
        "<b>Weather and traffic speed matter for the city as a whole but did not improve the hour-by-hour regional "
        "forecast.</b> Rain raises the city-wide crash rate by about 15 %, yet the forecast for a single region in "
        "a single hour was just as good without the weather and bus-speed inputs. We report that honestly."])
TECH([f"<b>Model A.</b> All three learners are within 0.003 ROC-AUC of each other on each feature set "
      f"(context ≈ {f3(_g(_sev, 'gbt__context', 'test', 'roc_auc'))}, full ≈ {f3(_g(_sev, 'gbt__full', 'test', 'roc_auc'))}), "
      "with non-overlapping bootstrap intervals between the two feature sets. The decisive information is the "
      "collision type and the number of units, not model capacity. Before the crash, the strongest signals are "
      "location (region), road type, traffic control and intersections — engineering factors a city can change.",
      f"<b>Model B.</b> The static historical map already achieves ROC-AUC {f3(_g(_cd, 'baseline_hist_rate', 'test', 'roc_auc'))} "
      f"and PAI@5 % {_g(_cd, 'baseline_hist_rate', 'test_hotspot', 'top5pct', 'pai'):.2f}; GBT adds lags, a spatial "
      f"lag and daily weather and reaches {f3(_g(_cd, 'gbt', 'test', 'roc_auc'))} / "
      f"{_g(_cd, 'gbt', 'test_hotspot', 'top5pct', 'pai'):.2f}. Crash locations are dominated by persistent "
      "structure (Moran's I ≈ 0.55), so the marginal value of daily dynamics is small — a common finding in "
      "hotspot-forecasting literature.",
      f"<b>Model C.</b> Seasonal baseline {pc(_g(_rh, 'baseline_seasonal_how', 'test', 'deviance_explained'))}, "
      f"Poisson GLM {pc(_g(_rh, 'poisson_glm', 'test', 'deviance_explained'))}, GBT "
      f"{pc(_g(_rh, 'gbt', 'test', 'deviance_explained'))}. Hourly regional counts (mean ≈ 0.42) are mostly Poisson "
      "noise around a stable seasonal profile, so the explainable share is limited. The fusion ablation is flat "
      f"(no weather {pc(_g(_rh, 'gbt_no_weather', 'test', 'deviance_explained'))}, no congestion "
      f"{pc(_g(_rh, 'gbt_no_congestion', 'test', 'deviance_explained'))}, neither "
      f"{pc(_g(_rh, 'gbt_no_weather_no_congestion', 'test', 'deviance_explained'))}): differences of ±0.1 point are "
      "within noise. Reasons: (i) one weather point for the whole city and few wet hours per region-hour cell; "
      "(ii) the 15 % rain effect is small relative to Poisson noise at μ ≈ 0.4; (iii) the lag features already "
      "absorb part of any weather or traffic signal; (iv) the speed ratio mostly proxies traffic volume, which the "
      "hour-of-week profile already captures."])
NOTE("A negative ablation is a result, not a failure: it tells a city that, for hourly regional staffing, a good "
     "seasonal profile plus recent counts is enough, while weather and congestion are better used as city-wide "
     "alert multipliers and for explaining risk (Ch. 7.2).", "How to present the fusion result")
H2("Limitations")
BUL(["<b>Reporting bias:</b> police reports miss minor crashes; 'UNKNOWN' categories and estimated dates exist; "
     "injury classification is made at the scene.",
     "<b>No exposure for space:</b> cells with more traffic naturally have more crashes; without traffic volumes per "
     "street we map crash risk per area, not per vehicle-kilometre.",
     "<b>Weather resolution:</b> one ERA5 point for the city (≈ 30 km grid); local showers are smoothed out.",
     "<b>Congestion coverage:</b> bus-GPS speeds exist only for arterials with bus routes and for ~85 % of crash "
     "hours; region boxes are coarse (29 regions).",
     "<b>Single machine:</b> Hadoop in standalone mode, Spark in local mode, a single Kafka broker; scaling results "
     "are for 1–4 cores, not a cluster.",
     "<b>Streaming demo</b> replays one historical week at 3,600× speed; it demonstrates correctness and latency of "
     "the pipeline, not production load.",
     "<b>No social-media signal</b> (no public historical source) — one data source of the original proposal is "
     "therefore not covered."])
H2("Future work")
BUL(["Road-segment network analysis (snap crashes to street centre-lines; network-constrained KDE).",
     "Traffic-volume exposure (annual average daily traffic) to estimate risk per vehicle-kilometre.",
     "Gridded or radar precipitation and live weather APIs for local, real-time weather.",
     "Citizen reports (Chicago 311: traffic-signal outages, potholes) as the 'social' incident stream.",
     "Deployment on a real cluster (YARN/Kubernetes), Kafka with schema registry, model monitoring and periodic "
     "retraining; Grafana on the alert tables."])
