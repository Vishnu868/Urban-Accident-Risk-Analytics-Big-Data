# Results

Everything here was produced by `scripts/run_all.sh` on the **real** Chicago data (2018–2025), except
`synthetic_sanity/`, which is the clearly labelled synthetic pipeline check.

| Path | Contents |
|---|---|
| `ingestion_stats.json`, `cleaning_stats.json` | bronze ingestion and silver cleaning/fusion statistics |
| `eda/*.csv` | outputs of the 16 HiveQL queries in `hive/queries.sql` |
| `report_numbers.json` | derived numbers (exposure-adjusted weather rate ratios, etc.) |
| `hotspots/` | `cells.csv` (per-cell counts, Gi* z / FDR p / class, Mann–Kendall trend), `top25_cells.csv`, `summary.json` (Moran's I, concentration), `kde.npz` |
| `mapreduce/` | Hadoop job summary + counters and Spark cross-check (`summary_hadoop.json`), per-cell counts |
| `severity_injury/`, `severity_ksi/` | Model A metrics (val/test, bootstrap CI, feature importance) and 2025 test predictions |
| `risk_cell_day/` | Model B metrics (ROC/PR, hit rate, PAI) and the 2025 per-cell risk surface |
| `risk_region_hour/` | Model C metrics incl. the fusion ablation, hourly/regional profiles, 2025 predictions |
| `streaming/` | speed-layer summary (latency, micro-batches, stream-vs-batch agreement, forecast accuracy), zone alerts, triage sample |
| `benchmark/` | Spark scaling runs (cores, data volume) |
| `models/` | saved Spark MLlib `PipelineModel`s: `severity_gbt_context`, `severity_gbt_full`, `cell_day_gbt`, `region_hour_gbt`, `region_hour_poisson_glm` |
| `dashboard/` | `risk_dashboard.html` (self-contained Plotly) and `hotspot_map.html` (Folium/Leaflet; needs internet for map tiles) |
| `synthetic_sanity/` | SYNTHETIC data only: planted-hotspot check of the same pipeline |

Load a model:

```python
from pyspark.ml import PipelineModel
model = PipelineModel.load("results/models/severity_gbt_full")
```
