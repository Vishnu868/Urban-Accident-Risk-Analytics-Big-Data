"""Dashboards: interactive hotspot map (Folium/Leaflet) and analytics dashboard (Plotly).

    python src/dashboard.py
    -> results/dashboard/hotspot_map.html, results/dashboard/risk_dashboard.html

Everything is read from results/ (no Spark needed), so the dashboards can be rebuilt instantly.
"""
import json
import os

import folium
import numpy as np
import pandas as pd
import plotly.graph_objects as go
from folium.plugins import HeatMap

from config import CELL_DLAT, CELL_DLNG, RAW, RESULTS

OUT = os.path.join(RESULTS, "dashboard")
SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
BLUES = ["#cce3fd", "#9dc8f7", "#6aabf1", "#338ced", "#2370cd", "#1757ac", "#0e3d7e"]
GI_COLORS = {"hot spot 99%": "#b3191a", "hot spot 95%": "#ec4647", "hot spot 90%": "#f59a9a",
             "not significant": "#bdbdbd", "cold spot 90%": "#9dc8f7", "cold spot 95%": "#338ced",
             "cold spot 99%": "#1757ac"}
INK, INK2, GRID = "#191919", "#666666", "#e7e7e7"
DOW = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"]


def load_json(path):
    p = os.path.join(RESULTS, path)
    return json.load(open(p)) if os.path.exists(p) else None


def load_csv(path):
    p = os.path.join(RESULTS, path)
    return pd.read_csv(p) if os.path.exists(p) else None


def cell_bounds(lat, lng):
    return [[lat - CELL_DLAT / 2, lng - CELL_DLNG / 2], [lat + CELL_DLAT / 2, lng + CELL_DLNG / 2]]


def hotspot_map():
    cells = load_csv("hotspots/cells.csv")
    if cells is None:
        return None
    m = folium.Map(location=[41.84, -87.68], zoom_start=11, tiles="OpenStreetMap", control_scale=True)
    g1 = folium.FeatureGroup(name="Getis-Ord Gi* hot / cold spots (all crashes, 2019-2025)", show=True)
    for r in cells.itertuples():
        if r.gi_class == "not significant":
            continue
        trend = f"<br>trend: {r.hotspot_trend}" if isinstance(r.hotspot_trend, str) and r.hotspot_trend else ""
        folium.Rectangle(cell_bounds(r.lat, r.lng), color=None, weight=0, fill=True,
                         fill_color=GI_COLORS[r.gi_class], fill_opacity=0.55,
                         tooltip=(f"<b>{r.gi_class}</b> (z = {r.gi_z:.1f}){trend}<br>{r.crashes:,} crashes, "
                                  f"{r.ksi_crashes} KSI<br>main street: {r.top_street}")).add_to(g1)
    g1.add_to(m)
    g2 = folium.FeatureGroup(name="Gi* hot spots of KSI crashes", show=False)
    for r in cells[cells.gi_ksi_class.str.startswith("hot")].itertuples():
        folium.Rectangle(cell_bounds(r.lat, r.lng), color=None, weight=0, fill=True,
                         fill_color=GI_COLORS[r.gi_ksi_class], fill_opacity=0.6,
                         tooltip=f"KSI {r.gi_ksi_class}: {r.ksi_crashes} KSI crashes, {r.fatalities} deaths").add_to(g2)
    g2.add_to(m)
    HeatMap(cells[["lat", "lng", "crashes"]].values.tolist(), name="Crash density (heat map)", radius=18,
            blur=22, show=False).add_to(m)
    risk = load_csv("risk_cell_day/cell_risk_2025.csv")
    if risk is not None:
        g3 = folium.FeatureGroup(name="2025 forecast risk (GBT, mean daily P(crash))", show=False)
        risk = risk.merge(cells[["cell_id", "lat", "lng"]], on="cell_id")
        q = np.quantile(risk.pred_risk, np.linspace(0, 1, len(BLUES) + 1)[1:-1])
        for r in risk.itertuples():
            col = BLUES[int(np.searchsorted(q, r.pred_risk))]
            folium.Rectangle(cell_bounds(r.lat, r.lng), color=None, weight=0, fill=True, fill_color=col,
                             fill_opacity=0.6, tooltip=f"forecast P(crash/day) = {r.pred_risk:.2f}<br>"
                                                       f"observed 2025: {int(r.crashes_2025)} crashes").add_to(g3)
        g3.add_to(m)
    reg_path = os.path.join(RAW, "congestion", "regions.csv")
    by_region = load_csv("risk_region_hour/test_by_region.csv")
    if os.path.exists(reg_path):
        regs = pd.read_csv(reg_path)
        g4 = folium.FeatureGroup(name="Traffic Tracker regions (2025 observed vs forecast)", show=False)
        for r in regs.itertuples():
            tip = f"<b>{r.region}</b> (region {r.region_id})"
            if by_region is not None and r.region_id in set(by_region.region_id):
                b = by_region[by_region.region_id == r.region_id].iloc[0]
                tip += f"<br>2025 crashes: {int(b.observed):,}<br>GBT forecast: {b.gbt:,.0f}"
            folium.Rectangle([[r.south, r.west], [r.north, r.east]], color="#2370cd", weight=1.2, fill=False,
                             tooltip=tip).add_to(g4)
        g4.add_to(m)
    top = load_csv("hotspots/top25_cells.csv")
    if top is not None:
        g5 = folium.FeatureGroup(name="Top 25 crash cells", show=True)
        for i, r in enumerate(top.itertuples(), 1):
            folium.CircleMarker([r.lat, r.lng], radius=5, color="#ffffff", weight=1.5, fill=True,
                                fill_color=INK, fill_opacity=0.9,
                                tooltip=f"#{i} {r.top_street}: {r.crashes:,} crashes, {r.ksi_crashes} KSI").add_to(g5)
        g5.add_to(m)
    legend = "".join(f'<div><span style="display:inline-block;width:12px;height:12px;background:{c};'
                     f'margin-right:6px;border-radius:2px"></span>{k}</div>' for k, c in GI_COLORS.items())
    m.get_root().html.add_child(folium.Element(
        '<div style="position:fixed;bottom:24px;left:12px;z-index:9999;background:#fff;padding:8px 10px;'
        'border-radius:6px;font:12px system-ui,sans-serif;color:#191919;box-shadow:0 1px 4px rgba(0,0,0,.2)">'
        f'<b>Getis-Ord Gi*</b> (FDR-adjusted)<br>{legend}</div>'))
    folium.LayerControl(collapsed=False).add_to(m)
    os.makedirs(OUT, exist_ok=True)
    path = os.path.join(OUT, "hotspot_map.html")
    m.save(path)
    return path


def styled(fig, title, height=330):
    fig.update_layout(title=dict(text=title, font=dict(size=14, color=INK), x=0.01), height=height, autosize=True,
                      margin=dict(l=50, r=20, t=46, b=40), paper_bgcolor="#ffffff", plot_bgcolor="#ffffff",
                      font=dict(family="system-ui, -apple-system, Segoe UI, sans-serif", color=INK2, size=11),
                      legend=dict(orientation="h", y=-0.18), hoverlabel=dict(font_size=12))
    fig.update_xaxes(gridcolor=GRID, linecolor="#c2c2c2", zeroline=False)
    fig.update_yaxes(gridcolor=GRID, linecolor="#c2c2c2", zeroline=False)
    return fig


def risk_dashboard():
    figs, tiles = [], []
    ys = load_csv("eda/yearly_summary.csv")
    if ys is not None:
        tiles += [("Crashes 2019-2025", f"{ys.crashes.sum():,}"),
                  ("Injury-crash share", f"{ys.injury_crashes.sum() / ys.crashes.sum():.1%}"),
                  ("KSI crashes", f"{ys.ksi_crashes.sum():,}"), ("Fatalities", f"{int(ys.fatalities.sum()):,}")]
        f = go.Figure(go.Bar(x=ys.year, y=ys.crashes, marker_color=SERIES[0], name="crashes",
                             hovertemplate="%{x}: %{y:,} crashes<extra></extra>"))
        figs.append(styled(f, "Reported crashes per year"))
    hd = load_csv("eda/hour_by_dow.csv")
    if hd is not None:
        z = hd.pivot(index="dow", columns="hour", values="crashes").reindex(range(1, 8))
        f = go.Figure(go.Heatmap(z=z.values, x=list(range(24)), y=DOW, colorscale=[[i / 6, c] for i, c in
                                                                                   enumerate(BLUES)],
                                 hovertemplate="%{y} %{x}:00 - %{z:,} crashes<extra></extra>",
                                 colorbar=dict(title="crashes")))
        figs.append(styled(f, "When crashes happen (hour x day of week, 2019-2025)"))
    we = load_csv("eda/weather_exposure_rate.csv")
    if we is not None:
        order = [x for x in ["dry", "fog", "light_rain", "heavy_rain", "snow"] if x in set(we.state)]
        we = we.set_index("state").loc[order].reset_index()
        we["state"] = we.state.str.replace("_", " ")
        f = go.Figure(go.Bar(x=we.state, y=we.crashes_per_hour, marker_color=SERIES[0],
                             customdata=we.hours, hovertemplate="%{x}: %{y:.2f} crashes/hour "
                                                                "(%{customdata:,} hours)<extra></extra>"))
        figs.append(styled(f, "Crash rate per hour of exposure, by ERA5 weather state"))
    cd = load_csv("eda/congestion_decile_rate.csv")
    if cd is not None:
        f = go.Figure(go.Scatter(x=cd.decile, y=cd.crashes_per_region_hour, mode="lines+markers",
                                 line=dict(color=SERIES[1], width=2), marker=dict(size=8),
                                 hovertemplate="decile %{x}: %{y:.3f} crashes/region-hour<extra></extra>"))
        f.update_xaxes(title="decile of previous-hour bus speed / typical speed (1 = most congested)")
        figs.append(styled(f, "Congestion vs crash rate (CTA bus-GPS speed ratio deciles)"))
    th = load_csv("risk_region_hour/test_by_hour.csv")
    if th is not None:
        f = go.Figure()
        for i, (col, name) in enumerate([("observed", "observed 2025"), ("gbt", "GBT forecast"),
                                         ("seasonal", "seasonal baseline")]):
            f.add_trace(go.Scatter(x=th.hour, y=th[col], name=name, mode="lines+markers",
                                   line=dict(color=SERIES[i], width=2, dash="dot" if col == "seasonal" else None),
                                   marker=dict(size=7)))
        f.update_layout(hovermode="x unified")
        f.update_xaxes(title="hour of day")
        figs.append(styled(f, "Region-hour forecast vs observed, test year 2025 (mean crashes per region-hour)"))
    rows = []
    sev = load_json("severity_injury/metrics.json")
    if sev:
        for k, v in sev["results"].items():
            rows.append(("A severity (injury)", k, v["test"]["roc_auc"], "ROC-AUC"))
    cdm = load_json("risk_cell_day/metrics.json")
    if cdm:
        for k, v in cdm["results"].items():
            rows.append(("B cell-day hotspot", k, v["test_hotspot"]["top5pct"]["pai"], "PAI @ top 5%"))
    rhm = load_json("risk_region_hour/metrics.json")
    if rhm:
        for k, v in rhm["results"].items():
            rows.append(("C region-hour count", k, v["test"]["deviance_explained"], "deviance explained"))
    for task in dict.fromkeys(r[0] for r in rows):
        sub = [r for r in rows if r[0] == task]
        f = go.Figure(go.Bar(y=[r[1] for r in sub], x=[r[2] for r in sub], orientation="h",
                             marker_color=[SERIES[1] if ("baseline" in r[1] or "prior" in r[1]) else SERIES[0]
                                           for r in sub],
                             hovertemplate="%{y}: %{x:.3f}<extra></extra>"))
        f.update_xaxes(title=sub[0][3])
        f.update_yaxes(autorange="reversed")
        figs.append(styled(f, f"Test 2025 - task {task} (orange = baseline)", height=300))
    zones = load_csv("streaming/zone_alerts.csv")
    if zones is not None and len(zones):
        z = zones.sort_values("hour_ts")
        f = go.Figure()
        f.add_trace(go.Scatter(x=z.hour_ts, y=z.observed_crashes, mode="markers", name="observed (region-hour)",
                               marker=dict(size=6, color=SERIES[0], opacity=0.5)))
        an = z[z.anomaly]
        f.add_trace(go.Scatter(x=an.hour_ts, y=an.observed_crashes, mode="markers", name="anomaly alert (p<0.01)",
                               marker=dict(size=10, color=SERIES[7], line=dict(color="#fff", width=2))))
        figs.append(styled(f, "Streaming replay (2025-06-02 week): live region windows and Poisson anomaly alerts"))
    tiles_html = "".join(f'<div class="tile"><div class="tl">{a}</div><div class="tv">{b}</div></div>'
                         for a, b in tiles)
    body = "".join(f'<div class="card">{f.to_html(full_html=False, include_plotlyjs=False, default_width="100%", config={"responsive": True, "displaylogo": False})}</div>' for f in figs)
    from plotly.offline import get_plotlyjs
    plotly_js = get_plotlyjs()     # embedded: the dashboard works offline as a single file
    html = f"""<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width">
<title>Urban Accident Risk Dashboard</title>
<script>{plotly_js}</script>
<style>body{{margin:0;background:#f9f9f9;font-family:system-ui,-apple-system,"Segoe UI",sans-serif;color:{INK}}}
header{{padding:18px 20px 4px}} h1{{font-size:20px;margin:0}} p{{color:{INK2};margin:4px 0 0;font-size:13px}}
.tiles{{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:12px;padding:12px 20px}}
.tile{{background:#fff;border-radius:8px;padding:12px 14px;box-shadow:0 0 0 1px rgba(11,11,11,.08)}}
.tl{{font-size:12px;color:{INK2}}} .tv{{font-size:24px;font-weight:600;margin-top:4px}}
.grid{{display:grid;grid-template-columns:repeat(auto-fit,minmax(520px,1fr));gap:12px;padding:0 20px 20px}}
.card{{min-width:0;background:#fff;border-radius:8px;box-shadow:0 0 0 1px rgba(11,11,11,.08);overflow:hidden}}
@media(max-width:600px){{.grid{{grid-template-columns:1fr;padding:0 8px 16px}}}}</style></head><body>
<header><h1>Urban Accident Risk Analytics - Chicago</h1><p>Real data: Chicago Traffic Crashes, CTA Traffic
Tracker bus-GPS congestion, ERA5 weather. Train 2019-2023, validation 2024, test 2025.
<a href="hotspot_map.html">Open the hotspot map</a></p></header>
<div class="tiles">{tiles_html}</div><div class="grid">{body}</div>
<script>window.addEventListener("load",()=>document.querySelectorAll(".js-plotly-plot").forEach(p=>Plotly.Plots.resize(p)));</script>
</body></html>"""
    os.makedirs(OUT, exist_ok=True)
    path = os.path.join(OUT, "risk_dashboard.html")
    open(path, "w").write(html)
    return path


def main():
    print(hotspot_map())
    print(risk_dashboard())


if __name__ == "__main__":
    main()
