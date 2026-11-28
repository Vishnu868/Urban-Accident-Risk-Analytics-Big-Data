"""Task A - crash severity risk: will a reported crash involve an injury?  (Spark MLlib)

    python src/severity_model.py                    # injury label, both feature sets, all models
    python src/severity_model.py --label ksi        # killed-or-seriously-injured label

Temporal split: train 2019-2023, validation 2024 (threshold + model selection), test 2025.
Feature sets
  context : what is known about the place and conditions before the crash happens
            (time, location, weather, light, road surface, control device, road layout, speed
            limit, CTA bus-GPS speed in the previous hour)
  full    : context + crash characteristics known once the report arrives (collision type,
            primary cause, hit-and-run, number of units) - used for real-time triage
Models: prior-rate baseline, logistic regression, random forest, gradient-boosted trees, all with
balanced class weights.
"""
import argparse
import json
import os
import time

import numpy as np
from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression, RandomForestClassifier
from pyspark.ml.feature import Imputer, OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from config import MODELS, RESULTS, TRAIN_END, VAL_END, spark_session
from metrics import best_f1_threshold, binary_metrics, bootstrap_ci

NUM_CONTEXT = ["hour", "dow", "month", "is_weekend", "speed_limit", "temp_c", "rh", "precipitation", "precip_3h",
               "snowfall", "snow_depth", "wind_kmh", "is_day", "speed_prev_h", "speed_ratio", "lat", "lng",
               "intersection_related", "work_zone"]
CAT_CONTEXT = ["weather_condition", "lighting_condition", "roadway_surface_cond", "traffic_control_device",
               "trafficway_type", "alignment", "road_defect", "region_str"]
NUM_CRASH = ["hit_and_run", "num_units"]
CAT_CRASH = ["first_crash_type", "prim_contributory_cause"]


def feature_lists(fs):
    if fs == "context":
        return NUM_CONTEXT, CAT_CONTEXT
    return NUM_CONTEXT + NUM_CRASH, CAT_CONTEXT + CAT_CRASH


def load(spark, label):
    df = (spark.table("urban_mobility.crashes_clean")
          .where("geo_valid = 1 AND year >= 2019 AND label_injury IS NOT NULL")
          .withColumn("label", F.col(f"label_{label}").cast("double"))
          .withColumn("region_str", F.coalesce(F.col("region_id").cast("string"), F.lit("none")))
          .withColumn("num_units", F.least(F.col("num_units"), F.lit(6)).cast("double")))
    for c in set(NUM_CONTEXT + NUM_CRASH):
        df = df.withColumn(c, F.col(c).cast("double"))
    split = (F.when(F.col("crash_day") <= F.lit(TRAIN_END).cast("date"), "train")
             .when(F.col("crash_day") <= F.lit(VAL_END).cast("date"), "val").otherwise("test"))
    return df.withColumn("split", split)


def build_pipeline(model, num, cat, onehot):
    stages = [Imputer(inputCols=num, outputCols=[c + "_imp" for c in num], strategy="median")]
    stages += [StringIndexer(inputCol=c, outputCol=c + "_idx", handleInvalid="keep", stringOrderType="frequencyDesc")
               for c in cat]
    cat_cols = [c + "_idx" for c in cat]
    if onehot:
        stages.append(OneHotEncoder(inputCols=cat_cols, outputCols=[c + "_oh" for c in cat], handleInvalid="keep"))
        cat_cols = [c + "_oh" for c in cat]
    stages.append(VectorAssembler(inputCols=[c + "_imp" for c in num] + cat_cols, outputCol="raw_features",
                                  handleInvalid="keep"))
    if onehot:
        stages.append(StandardScaler(inputCol="raw_features", outputCol="features", withMean=False))
    else:
        stages[-1].setOutputCol("features")
    return Pipeline(stages=stages + [model])


def models(seed=42):
    return {
        "logistic_regression": (LogisticRegression(labelCol="label", weightCol="w", maxIter=100, regParam=1e-3,
                                                   elasticNetParam=0.0), True),
        "random_forest": (RandomForestClassifier(labelCol="label", weightCol="w", numTrees=100, maxDepth=10,
                                                 maxBins=64, minInstancesPerNode=20, subsamplingRate=0.7,
                                                 featureSubsetStrategy="sqrt", seed=seed), False),
        "gbt": (GBTClassifier(labelCol="label", weightCol="w", maxIter=120, maxDepth=6, stepSize=0.1,
                              maxBins=64, minInstancesPerNode=20, subsamplingRate=0.8, seed=seed), False),
    }


def importances(pm, num, cat):
    names = [c for c in num] + [c for c in cat]
    imp = pm.stages[-1].featureImportances.toArray()
    return dict(sorted(zip(names, map(float, imp)), key=lambda kv: -kv[1]))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--label", choices=["injury", "ksi"], default="injury")
    ap.add_argument("--feature-sets", default="context,full")
    ap.add_argument("--models", default="logistic_regression,random_forest,gbt")
    ap.add_argument("--sample", type=float, default=1.0, help="fraction of training rows (for quick runs)")
    args = ap.parse_args()
    spark = spark_session("UARA-severity")
    out_dir = os.path.join(RESULTS, f"severity_{args.label}")
    os.makedirs(out_dir, exist_ok=True)
    df = load(spark, args.label)
    p_train = df.where("split = 'train'").agg(F.avg("label")).first()[0]
    df = df.withColumn("w", F.when(F.col("label") == 1, 0.5 / p_train).otherwise(0.5 / (1 - p_train)))
    train = df.where("split = 'train'")
    if args.sample < 1:
        train = train.sample(fraction=args.sample, seed=1)
    train = train.cache()
    val, test = df.where("split = 'val'").cache(), df.where("split = 'test'").cache()
    counts = {s: d.count() for s, d in (("train", train), ("val", val), ("test", test))}
    rates = {s: d.agg(F.avg("label")).first()[0] for s, d in (("train", train), ("val", val), ("test", test))}
    print("rows", counts, "positive rates", {k: round(v, 4) for k, v in rates.items()})
    report = {"label": args.label, "rows": counts, "positive_rate": rates, "results": {}}

    def collect(pred):
        pdf = pred.select("label", vector_to_array("probability")[1].alias("p")).toPandas()
        return pdf["label"].to_numpy().astype(int), pdf["p"].to_numpy()

    # prior baseline: everyone gets the training base rate (ROC-AUC = 0.5 by construction)
    yv = np.array(val.select("label").toPandas()["label"], dtype=int)
    yt = np.array(test.select("label").toPandas()["label"], dtype=int)
    report["results"]["prior_baseline"] = {"test": binary_metrics(yt, np.full(len(yt), p_train), p_train)}

    curves = {}
    for fs in args.feature_sets.split(","):
        num, cat = feature_lists(fs)
        for name in args.models.split(","):
            model, onehot = models()[name]
            t = time.time()
            pm = build_pipeline(model, num, cat, onehot).fit(train)
            fit_s = time.time() - t
            yv, pv = collect(pm.transform(val))
            yt, pt = collect(pm.transform(test))
            thr = best_f1_threshold(yv, pv)
            from sklearn.metrics import roc_auc_score
            res = {"fit_seconds": round(fit_s, 1), "val": binary_metrics(yv, pv, thr),
                   "test": binary_metrics(yt, pt, thr),
                   "test_roc_auc_ci95": bootstrap_ci(yt, pt, roc_auc_score, n=200)}
            if name != "logistic_regression":
                res["feature_importance"] = importances(pm, num, cat)
            key = f"{name}__{fs}"
            report["results"][key] = res
            curves[key] = (yt, pt)
            print(f"{key:35s} fit {fit_s:6.0f}s  val AUC {res['val']['roc_auc']:.4f}  test AUC "
                  f"{res['test']['roc_auc']:.4f}  PR-AUC {res['test']['pr_auc']:.4f}  F1 {res['test']['f1']:.4f}")
            if name == "gbt" and args.label == "injury":
                pm.write().overwrite().save(os.path.join(MODELS, f"severity_gbt_{fs}"))
            with open(os.path.join(out_dir, "metrics.json"), "w") as f:
                json.dump(report, f, indent=2)
    # compact test predictions for figures (ROC / PR / calibration)
    np.savez_compressed(os.path.join(out_dir, "test_predictions.npz"),
                        **{k + "__y": v[0].astype(np.int8) for k, v in curves.items()},
                        **{k + "__p": v[1].astype(np.float32) for k, v in curves.items()})
    spark.stop()


if __name__ == "__main__":
    main()
