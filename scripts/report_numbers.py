"""Derived numbers quoted in REPORT.md and the guide (from results/eda/*.csv) -> results/report_numbers.json.

    python scripts/report_numbers.py
"""
import json
import os
import sys

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from config import RESULTS  # noqa: E402


def adjusted_rr(wh, state):
    """Indirectly standardised rate ratio (state vs dry), standardised on clock hour."""
    d = wh.pivot(index="hour", columns="state", values=["hours", "crashes_per_hour"])
    obs = (d["hours"][state] * d["crashes_per_hour"][state]).sum()
    exp = (d["hours"][state] * d["crashes_per_hour"]["dry"]).sum()
    rr = obs / exp
    se = 1 / np.sqrt(obs)                      # Poisson SE of log(observed); expected treated as fixed
    return float(rr), [float(rr * np.exp(-1.96 * se)), float(rr * np.exp(1.96 * se))]


def main():
    e = os.path.join(RESULTS, "eda")
    out = {}
    wh = pd.read_csv(os.path.join(e, "weather_by_hour_exposure.csv"))
    for s in ("rain", "snow"):
        if s in set(wh.state):
            out[f"{s}_rr_adj"], out[f"{s}_rr_adj_ci95"] = adjusted_rr(wh, s)
    we = pd.read_csv(os.path.join(e, "weather_exposure_rate.csv")).set_index("state")
    dry = we.loc["dry", "crashes_per_hour"]
    out["crude_rr_vs_dry"] = {s: float(we.loc[s, "crashes_per_hour"] / dry) for s in we.index if s != "dry"}
    ys = pd.read_csv(os.path.join(e, "yearly_summary.csv"))
    out["study_crashes"] = int(ys.crashes.sum())
    out["study_ksi"] = int(ys.ksi_crashes.sum())
    out["study_deaths"] = int(ys.fatalities.sum())
    hd = pd.read_csv(os.path.join(e, "hour_by_dow.csv"))
    peak = hd.loc[hd.crashes.idxmax()]
    out["peak_hour_dow"] = {"dow": int(peak.dow), "hour": int(peak.hour), "crashes": int(peak.crashes)}
    li = pd.read_csv(os.path.join(e, "lighting_condition.csv")).set_index("lighting_condition")
    out["ksi_rate_dark_lighted_vs_daylight"] = float(li.loc["DARKNESS, LIGHTED ROAD", "ksi_rate"] /
                                                     li.loc["DAYLIGHT", "ksi_rate"])
    sl = pd.read_csv(os.path.join(e, "speed_limit.csv")).set_index("speed_limit")
    out["ksi_rate_35_vs_30"] = float(sl.loc[35, "ksi_rate"] / sl.loc[30, "ksi_rate"])
    ct = pd.read_csv(os.path.join(e, "crash_type.csv")).set_index("first_crash_type")
    out["pedestrian_injury_rate"] = float(ct.loc["PEDESTRIAN", "injury_rate"])
    out["pedestrian_ksi_rate"] = float(ct.loc["PEDESTRIAN", "ksi_rate"])
    with open(os.path.join(RESULTS, "report_numbers.json"), "w") as f:
        json.dump(out, f, indent=2)
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
