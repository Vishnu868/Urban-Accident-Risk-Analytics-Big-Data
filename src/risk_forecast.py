"""Tasks B and C - spatio-temporal crash-risk forecasting with Spark MLlib.

    python src/risk_forecast.py --task cell_day      # B: which ~1 km cells will have a crash tomorrow?
    python src/risk_forecast.py --task region_hour   # C: how many crashes per region in the next hour?

B  cell_day   binary target y>0 per cell-day. Baselines: static historical hotspot map (training
              rate per cell) and the last-28-days count. Models: logistic regression, random forest,
              GBT. Metrics: ROC-AUC, PR-AUC, Brier, and the hotspot-policing metrics hit rate / PAI
              when the top 1 / 5 / 10 % of cells are flagged each day.
C  region_hour count target per region-hour (29 CTA Traffic-Tracker regions). Baselines: seasonal
              region x hour-of-week mean, last-week same hour. Models: Poisson GLM (log link), random
              forest and GBT regressors. Ablation of the fused sources (no weather / no congestion /
              neither) on GBT measures the value of multi-source fusion.
Split for both: train 2019-2023, validation 2024, test 2025 (strictly forward in time).
"""
import argparse
import json
import os
import time

import numpy as np
from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression, RandomForestClassifier
from pyspark.ml.feature import OneHotEncoder, StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.ml.regression import GBTRegressor, GeneralizedLinearRegression, RandomForestRegressor
from pyspark.sql import functions as F

from config import MODELS, RESULTS, TRAIN_END, VAL_END, spark_session
from metrics import best_f1_threshold, binary_metrics, count_metrics, hotspot_hit_rate

CELL_FEATURES = ["y_lag1", "y_prev7", "y_prev28", "y_prev91", "y_prev365", "nbr_prev28", "hist_rate_cell",
                 "train_injury_rate", "cell_row", "cell_col", "dow", "month", "is_weekend", "holiday",
                 "precip_day", "snow_day", "tmin", "tmax", "gust_max", "snow_depth", "fog_hours"]
WEATHER_H = ["temp_c", "rh", "precipitation", "precip_3h", "snowfall", "snow_3h", "snow_depth", "cloud_cover",
             "wind_kmh", "gust_kmh", "is_day", "fog"]
CONGESTION_H = ["speed_prev_h", "speed_typical", "speed_ratio", "speed_missing", "buses_prev_h"]
BASE_H = ["region_id", "hour", "dow", "month", "is_weekend", "holiday", "y_lag1h", "y_prev24h", "y_prev7d",
          "hist_rate_how", "hist_rate_region", "log_hist"]


def split_col(time_col):
    return (F.when(F.col(time_col) <= F.lit(TRAIN_END).cast("date"), "train")
            .when(F.col(time_col) <= F.lit(VAL_END).cast("date"), "val").otherwise("test"))


def to_pandas(pred, cols, prob=True):
    sel = [F.col(c) for c in cols]
    sel.append((vector_to_array("probability")[1] if prob else F.col("prediction")).alias("score"))
    return pred.select(*sel).toPandas()


def cell_day(spark, out_dir):
    df = spark.table("urban_mobility.cell_day_panel").withColumn("split", split_col("day")) \
        .withColumn("label", (F.col("y") > 0).cast("double"))
    for c in CELL_FEATURES:
        df = df.withColumn(c, F.coalesce(F.col(c).cast("double"), F.lit(0.0)))
    df = df.select("cell_id", "day", "y", "label", "split", *CELL_FEATURES)
    train = df.where("split = 'train'").cache()
    val, test = df.where("split = 'val'").cache(), df.where("split = 'test'").cache()
    rows = {s: d.count() for s, d in (("train", train), ("val", val), ("test", test))}
    print("cell_day rows", rows)
    p = train.agg(F.avg("label")).first()[0]
    train = train.withColumn("w", F.when(F.col("label") == 1, 0.5 / p).otherwise(0.5 / (1 - p)))
    report = {"task": "cell_day", "rows": rows, "train_positive_rate": p,
              "n_cells": test.select("cell_id").distinct().count(), "results": {}}
    tv = val.select("cell_id", "day", "y", "label", "hist_rate_cell", "y_prev28").toPandas()
    tt = test.select("cell_id", "day", "y", "label", "hist_rate_cell", "y_prev28").toPandas()

    def evaluate(name, pv, pt, prob=True, extra=None):
        thr = best_f1_threshold(tv["label"].to_numpy(), pv)
        r = {"val": binary_metrics(tv["label"], pv, thr), "test": binary_metrics(tt["label"], pt, thr)}
        if not prob:
            r["val"].pop("brier"), r["test"].pop("brier")
        g = tt.assign(score=pt + 1e-9 * tt["hist_rate_cell"])   # deterministic tie-break
        r["test_hotspot"] = hotspot_hit_rate(g, "score", unit="day")
        r.update(extra or {})
        report["results"][name] = r
        print(f"{name:28s} test AUC {r['test']['roc_auc']:.4f}  PR-AUC {r['test']['pr_auc']:.4f}  "
              f"hit@5% {r['test_hotspot']['top5pct']['hit_rate']:.3f}  PAI@5% {r['test_hotspot']['top5pct']['pai']:.2f}")
        return pt

    evaluate("baseline_hist_rate", tv["hist_rate_cell"].to_numpy(), tt["hist_rate_cell"].to_numpy(), prob=False)
    evaluate("baseline_last28d", (tv["y_prev28"] + 1e-3 * tv["hist_rate_cell"]).to_numpy(),
             (tt["y_prev28"] + 1e-3 * tt["hist_rate_cell"]).to_numpy(), prob=False)
    asm = VectorAssembler(inputCols=CELL_FEATURES, outputCol="raw")
    cands = {
        "logistic_regression": [asm, StandardScaler(inputCol="raw", outputCol="features"),
                                LogisticRegression(labelCol="label", weightCol="w", maxIter=100, regParam=1e-4)],
        "random_forest": [asm.copy().setOutputCol("features"),
                          RandomForestClassifier(labelCol="label", weightCol="w", numTrees=80, maxDepth=10,
                                                 minInstancesPerNode=50, subsamplingRate=0.5, seed=42)],
        "gbt": [asm.copy().setOutputCol("features"),
                GBTClassifier(labelCol="label", weightCol="w", maxIter=100, maxDepth=6, stepSize=0.1,
                              minInstancesPerNode=50, subsamplingRate=0.7, seed=42)],
    }
    test_scores = {}
    for name, stages in cands.items():
        t = time.time()
        pm = Pipeline(stages=stages).fit(train)
        fit = round(time.time() - t, 1)
        # align predictions with the pandas frames by joining on keys
        pv = to_pandas(pm.transform(val), ["cell_id", "day"]).merge(tv[["cell_id", "day"]], on=["cell_id", "day"],
                                                                     how="right")["score"].to_numpy()
        pt = to_pandas(pm.transform(test), ["cell_id", "day"]).merge(tt[["cell_id", "day"]], on=["cell_id", "day"],
                                                                      how="right")["score"].to_numpy()
        extra = {"fit_seconds": fit}
        if name != "logistic_regression":
            extra["feature_importance"] = dict(sorted(zip(CELL_FEATURES, map(float, pm.stages[-1].featureImportances
                                                                              .toArray())), key=lambda kv: -kv[1]))
        test_scores[name] = evaluate(name, pv, pt, extra=extra)
        if name == "gbt":
            pm.write().overwrite().save(os.path.join(MODELS, "cell_day_gbt"))
    # per-cell 2025 risk surface for maps / dashboard (mean predicted daily risk vs observed crashes)
    tt["gbt_score"] = test_scores["gbt"]
    surf = tt.groupby("cell_id").agg(pred_risk=("gbt_score", "mean"), crashes_2025=("y", "sum"),
                                     hist_rate=("hist_rate_cell", "first")).reset_index()
    surf.to_csv(os.path.join(out_dir, "cell_risk_2025.csv"), index=False)
    daily = tt.assign(score=test_scores["gbt"]).groupby("day")
    report["test_daily_crashes_mean"] = float(daily["y"].sum().mean())
    return report


def region_hour(spark, out_dir):
    df = (spark.table("urban_mobility.region_hour_panel").withColumn("split", split_col("day"))
          .where(F.col("day") >= F.lit("2019-01-01").cast("date"))
          .withColumn("log_hist", F.log(F.col("hist_rate_how") + 1e-3))
          .withColumn("label", F.col("y").cast("double")))
    feats = BASE_H + WEATHER_H + CONGESTION_H
    for c in feats:
        df = df.withColumn(c, F.coalesce(F.col(c).cast("double"), F.lit(0.0)))
    df = df.withColumn("t", F.col("hour_ts").cast("long"))       # epoch key (unique across DST changes)
    df = df.select("t", "hour_ts", "day", "y", "label", "split", *feats)
    train = df.where("split = 'train'").cache()
    val, test = df.where("split = 'val'").cache(), df.where("split = 'test'").cache()
    rows = {s: d.count() for s, d in (("train", train), ("val", val), ("test", test))}
    print("region_hour rows", rows)
    report = {"task": "region_hour", "rows": rows, "results": {}}
    keys = ["region_id", "t"]
    tt = test.select(*keys, "hour_ts", "y", "hist_rate_how", "y_prev7d", "hour", "dow").toPandas()

    def evaluate(name, mu, extra=None):
        r = {"test": count_metrics(tt["y"], mu)}
        # ranking: each hour flag the top-3 of 29 regions; share of crashes captured
        g = tt.assign(score=mu + 1e-9 * tt["hist_rate_how"])
        r["test_top3_regions_capture"] = hotspot_hit_rate(g, "score", k_fracs=(3 / 29,), unit="t")
        r.update(extra or {})
        report["results"][name] = r
        print(f"{name:32s} dev.expl {r['test']['deviance_explained']:.4f}  MAE {r['test']['mae']:.4f}  "
              f"AUC(any) {r['test'].get('auc_any_crash', float('nan')):.4f}")
        return mu

    evaluate("baseline_seasonal_how", tt["hist_rate_how"].to_numpy())
    evaluate("baseline_last_week_rate", (tt["y_prev7d"] / 168.0).to_numpy())

    def glm_stages(cols):
        oh = OneHotEncoder(inputCols=["region_id", "hour", "dow", "month"],
                           outputCols=["region_oh", "hour_oh", "dow_oh", "month_oh"], dropLast=True)
        num = [c for c in cols if c not in ("region_id", "hour", "dow", "month")]
        asm = VectorAssembler(inputCols=num, outputCol="num_raw")
        sc = StandardScaler(inputCol="num_raw", outputCol="num_sc", withMean=True)
        asm2 = VectorAssembler(inputCols=["num_sc", "region_oh", "hour_oh", "dow_oh", "month_oh"], outputCol="features")
        return [oh, asm, sc, asm2, GeneralizedLinearRegression(family="poisson", link="log", labelCol="label",
                                                               maxIter=50, regParam=1e-4)]

    def gbt_stages(cols, seed=42):
        return [VectorAssembler(inputCols=cols, outputCol="features"),
                GBTRegressor(labelCol="label", maxIter=120, maxDepth=6, stepSize=0.1, minInstancesPerNode=100,
                             subsamplingRate=0.7, seed=seed)]

    def rf_stages(cols):
        return [VectorAssembler(inputCols=cols, outputCol="features"),
                RandomForestRegressor(labelCol="label", numTrees=60, maxDepth=10, minInstancesPerNode=100,
                                      subsamplingRate=0.5, seed=42)]

    runs = [("poisson_glm", glm_stages, feats), ("random_forest", rf_stages, feats), ("gbt", gbt_stages, feats),
            ("gbt_no_weather", gbt_stages, BASE_H + CONGESTION_H),
            ("gbt_no_congestion", gbt_stages, BASE_H + WEATHER_H),
            ("gbt_no_weather_no_congestion", gbt_stages, BASE_H)]
    preds = {}
    for name, fn, cols in runs:
        t = time.time()
        pm = Pipeline(stages=fn(cols)).fit(train)
        fit = round(time.time() - t, 1)
        pt = to_pandas(pm.transform(test), keys, prob=False).merge(tt[keys], on=keys, how="right")["score"]
        mu = np.clip(pt.to_numpy(), 1e-4, None)
        extra = {"fit_seconds": fit, "features": cols}
        if name.startswith("gbt") or name == "random_forest":
            extra["feature_importance"] = dict(sorted(zip(cols, map(float, pm.stages[-1].featureImportances
                                                                    .toArray())), key=lambda kv: -kv[1]))
        preds[name] = evaluate(name, mu, extra)
        if name in ("gbt", "poisson_glm"):
            pm.write().overwrite().save(os.path.join(MODELS, f"region_hour_{name}"))
    tt["gbt"], tt["glm"] = preds["gbt"], preds["poisson_glm"]
    tt.groupby(["hour"]).agg(observed=("y", "mean"), gbt=("gbt", "mean"), glm=("glm", "mean"),
                             seasonal=("hist_rate_how", "mean")).to_csv(os.path.join(out_dir, "test_by_hour.csv"))
    tt.groupby(["region_id"]).agg(observed=("y", "sum"), gbt=("gbt", "sum"),
                                  seasonal=("hist_rate_how", "sum")).to_csv(os.path.join(out_dir, "test_by_region.csv"))
    tt[["region_id", "hour_ts", "y", "gbt", "glm", "hist_rate_how"]].to_parquet(
        os.path.join(out_dir, "test_predictions.parquet"), index=False)
    return report


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--task", choices=["cell_day", "region_hour"], required=True)
    args = ap.parse_args()
    spark = spark_session(f"UARA-{args.task}")
    out_dir = os.path.join(RESULTS, f"risk_{args.task}")
    os.makedirs(out_dir, exist_ok=True)
    os.makedirs(MODELS, exist_ok=True)
    t0 = time.time()
    report = (cell_day if args.task == "cell_day" else region_hour)(spark, out_dir)
    report["total_seconds"] = round(time.time() - t0, 1)
    with open(os.path.join(out_dir, "metrics.json"), "w") as f:
        json.dump(report, f, indent=2, default=float)
    spark.stop()


if __name__ == "__main__":
    main()
