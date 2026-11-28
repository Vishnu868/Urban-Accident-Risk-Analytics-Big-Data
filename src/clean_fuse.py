"""Silver layer: clean the crash records and fuse them with weather and traffic congestion.

    python src/clean_fuse.py

Steps (all in Spark, results registered as Hive tables in `urban_mobility`):
  1. type casting, timestamp parsing, de-duplication on crash_record_id
  2. veracity rules: study window, Chicago bounding box, speed-limit range, unknown categories
  3. spatial keys: ~1 km grid cell and the Traffic-Tracker congestion region (bounding-box join)
  4. fusion: hourly ERA5 weather at the crash hour; CTA bus-GPS speed of the crash region in the
     PREVIOUS hour (so the feature is known before the crash) and its ratio to the typical speed
  5. labels: injury crash (injuries_total > 0) and KSI (fatal or incapacitating injury)
Cleaning statistics are written to results/cleaning_stats.json.
"""
import json
import os
import time

from pyspark.sql import Window
from pyspark.sql import functions as F

from config import (CELL_DLAT, CELL_DLNG, DOWNLOAD_START, LAKE, LAT_MAX, LAT_MIN, LNG_MAX, LNG_MIN, RESULTS,
                    STUDY_END, TRAIN_END, spark_session)

CATEGORICAL = ["weather_condition", "lighting_condition", "roadway_surface_cond", "traffic_control_device",
               "device_condition", "trafficway_type", "alignment", "road_defect", "first_crash_type",
               "prim_contributory_cause"]
FLAGS = ["intersection_related_i", "hit_and_run_i", "work_zone_i"]


def save(df, name, partition=None):
    w = df.write.mode("overwrite").format("parquet").option("path", os.path.join(LAKE, "silver", name))
    if partition:
        w = w.partitionBy(partition)
    w.saveAsTable(f"urban_mobility.{name}")


def clean_weather(spark):
    w = spark.table("urban_mobility.weather_hourly_raw").drop("_source")
    w = w.withColumn("hour_ts", F.to_timestamp("time", "yyyy-MM-dd'T'HH:mm"))
    num = [c for c in w.columns if c not in ("time", "hour_ts")]
    # DST fall-back produces two rows for the same local hour: average them
    w = w.groupBy("hour_ts").agg(*[F.avg(c).alias(c) for c in num])
    win = Window.orderBy("hour_ts").rowsBetween(-2, 0)
    w = (w.withColumn("precip_3h", F.sum("precipitation").over(win))
         .withColumn("snow_3h", F.sum("snowfall").over(win))
         .withColumnRenamed("temperature_2m", "temp_c").withColumnRenamed("relative_humidity_2m", "rh")
         .withColumnRenamed("wind_speed_10m", "wind_kmh").withColumnRenamed("wind_gusts_10m", "gust_kmh")
         .withColumn("fog", F.col("weather_code").isin(45, 48).cast("int"))
         .withColumn("wet", (F.col("precipitation") > 0.1).cast("int"))
         .withColumn("snowing", (F.col("snowfall") > 0).cast("int")))
    return w


def clean_congestion(spark):
    c = (spark.table("urban_mobility.congestion_hourly_raw")
         .withColumn("hour_ts", F.to_timestamp(F.concat(F.substring("day", 1, 10), F.lit(" "),
                                                        F.lpad("hour", 2, "0"), F.lit(":00")), "yyyy-MM-dd HH:mm"))
         .withColumn("region_id", F.col("region_id").cast("int"))
         .where("mean_speed > 0 AND mean_speed < 80")           # physically plausible arterial speeds (mph)
         .groupBy("region_id", "hour_ts").agg(F.avg("mean_speed").alias("speed"),
                                              F.sum("buses").alias("bus_count"),
                                              F.sum("n_estimates").alias("n_estimates")))
    # typical speed per region x day-of-week x hour, estimated on the training years only
    typ = (c.where(F.col("hour_ts") <= F.lit(TRAIN_END + " 23:59:59").cast("timestamp"))
           .groupBy("region_id", F.dayofweek("hour_ts").alias("dow"), F.hour("hour_ts").alias("hour"))
           .agg(F.expr("percentile_approx(speed, 0.5)").alias("speed_typical")))
    return c, typ


def clean_crashes(spark, regions, stats):
    raw = spark.table("urban_mobility.crashes_raw")
    stats["raw_rows"] = raw.count()
    df = raw.dropDuplicates(["crash_record_id"])
    stats["after_dedup"] = df.count()
    df = (df.withColumn("crash_ts", F.to_timestamp("crash_date", "yyyy-MM-dd'T'HH:mm:ss.SSS"))
          .where(F.col("crash_ts").isNotNull())
          .where((F.col("crash_ts") >= F.lit(DOWNLOAD_START).cast("timestamp")) &
                 (F.col("crash_ts") < F.date_add(F.lit(STUDY_END).cast("date"), 1).cast("timestamp"))))
    stats["in_window"] = df.count()

    def num(c, t="double"):
        # try_cast: malformed strings become NULL instead of failing the job (ANSI mode)
        v = F.col(c).try_cast("double")
        return F.when(v.isNotNull(), v.cast("long").cast("int")) if t == "int" else v

    out = df.select(
        F.col("crash_record_id").alias("crash_id"), "crash_ts",
        F.to_date("crash_ts").alias("crash_day"),
        F.date_trunc("hour", "crash_ts").alias("hour_ts"),
        F.year("crash_ts").alias("year"), F.month("crash_ts").alias("month"),
        F.hour("crash_ts").alias("hour"), F.dayofweek("crash_ts").alias("dow"),
        num("latitude").alias("lat"), num("longitude").alias("lng"),
        F.when(num("posted_speed_limit", "int").between(5, 70), num("posted_speed_limit", "int")).alias("speed_limit"),
        num("lane_cnt", "int").alias("lane_cnt"), num("num_units", "int").alias("num_units"),
        *[F.coalesce(F.upper(F.trim(F.col(c))), F.lit("UNKNOWN")).alias(c) for c in CATEGORICAL],
        *[F.coalesce((F.upper(F.col(c)) == "Y").cast("int"), F.lit(0)).alias(c.replace("_i", "")) for c in FLAGS],
        F.col("crash_date_est_i").isNotNull().cast("int").alias("date_estimated"),
        F.col("street_name"), F.col("beat_of_occurrence").alias("beat"),
        F.col("most_severe_injury"), F.col("crash_type"), F.col("damage"),
        num("injuries_total").alias("injuries_total"), num("injuries_fatal").alias("injuries_fatal"),
        num("injuries_incapacitating").alias("injuries_incapacitating"),
        num("injuries_non_incapacitating").alias("injuries_non_incap"))
    out = out.withColumn("is_weekend", F.col("dow").isin(1, 7).cast("int"))
    geo_ok = (F.col("lat").between(LAT_MIN, LAT_MAX) & F.col("lng").between(LNG_MIN, LNG_MAX))
    out = out.withColumn("geo_valid", F.coalesce(geo_ok, F.lit(False)).cast("int"))
    out = (out.withColumn("cell_row", F.when(F.col("geo_valid") == 1,
                                             F.floor((F.col("lat") - LAT_MIN) / CELL_DLAT).cast("int")))
              .withColumn("cell_col", F.when(F.col("geo_valid") == 1,
                                             F.floor((F.col("lng") - LNG_MIN) / CELL_DLNG).cast("int")))
              .withColumn("cell_id", F.when(F.col("geo_valid") == 1,
                                            F.concat_ws("_", "cell_row", "cell_col"))))
    # labels (rows whose injury fields are missing get null labels and are excluded from severity models)
    out = (out.withColumn("label_injury", F.when(F.col("injuries_total").isNotNull(),
                                                 (F.col("injuries_total") > 0).cast("int")))
              .withColumn("label_ksi", F.when(F.col("injuries_total").isNotNull(),
                                              ((F.coalesce(F.col("injuries_fatal"), F.lit(0)) +
                                                F.coalesce(F.col("injuries_incapacitating"), F.lit(0))) > 0)
                                              .cast("int"))))
    # congestion region: bounding-box (range) join against the 29 Traffic-Tracker regions (broadcast)
    r = F.broadcast(regions.select(F.col("region_id").cast("int").alias("r_id"), "west", "east", "south", "north"))
    cond = ((out.lng >= r.west) & (out.lng < r.east) & (out.lat >= r.south) & (out.lat < r.north))
    j = out.join(r, cond, "left")
    w = Window.partitionBy("crash_id").orderBy(F.col("r_id").asc_nulls_last())
    out = (j.withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
           .drop("_rn", "west", "east", "south", "north").withColumnRenamed("r_id", "region_id"))
    return out


def main():
    spark = spark_session("UARA-clean-fuse")
    t0, stats = time.time(), {}
    regions = spark.table("urban_mobility.congestion_regions")
    weather = clean_weather(spark)
    save(weather, "weather_hourly")
    cong, typ = clean_congestion(spark)
    save(cong, "congestion_hourly")
    save(typ, "congestion_typical")
    weather, cong, typ = (spark.table(f"urban_mobility.{t}") for t in
                          ("weather_hourly", "congestion_hourly", "congestion_typical"))

    crashes = clean_crashes(spark, regions, stats)
    wcols = ["hour_ts", "temp_c", "rh", "precipitation", "precip_3h", "snowfall", "snow_3h", "snow_depth",
             "cloud_cover", "wind_kmh", "gust_kmh", "weather_code", "is_day", "fog", "wet", "snowing"]
    fused = crashes.join(F.broadcast(weather.select(*wcols)), "hour_ts", "left")
    prev = cong.select("region_id", (F.col("hour_ts") + F.expr("INTERVAL 1 HOUR")).alias("hour_ts"),
                       F.col("speed").alias("speed_prev_h"))
    fused = (fused.join(prev, ["region_id", "hour_ts"], "left")
             .join(F.broadcast(typ), ["region_id", "dow", "hour"], "left")
             .withColumn("speed_ratio", F.col("speed_prev_h") / F.col("speed_typical")))
    save(fused, "crashes_clean", partition="year")
    c = spark.table("urban_mobility.crashes_clean")
    agg = c.agg(F.count("*").alias("rows"), F.sum("geo_valid").alias("geo_valid"),
                F.sum(F.col("region_id").isNotNull().cast("int")).alias("with_region"),
                F.sum(F.col("temp_c").isNotNull().cast("int")).alias("with_weather"),
                F.sum(F.col("speed_prev_h").isNotNull().cast("int")).alias("with_congestion"),
                F.sum(F.col("label_injury").isNotNull().cast("int")).alias("with_label"),
                F.avg("label_injury").alias("injury_rate"), F.avg("label_ksi").alias("ksi_rate"),
                F.countDistinct("cell_id").alias("cells")).first().asDict()
    stats.update({k: (round(v, 5) if isinstance(v, float) else v) for k, v in agg.items()})
    stats["seconds"] = round(time.time() - t0, 1)
    with open(os.path.join(RESULTS, "cleaning_stats.json"), "w") as f:
        json.dump(stats, f, indent=2)
    print(json.dumps(stats, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
