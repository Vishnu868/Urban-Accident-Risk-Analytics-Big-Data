"""Batch ingestion (bronze layer): raw CSV landing zone -> typed Parquet in the data lake + Hive tables.

    python src/ingest.py

Plays the role of Sqoop / Flume in the original design: every source is loaded with an explicit
schema, tagged with its source and load time, written as Parquet partitioned by year, and
registered in the Hive metastore (database `urban_mobility`). Ingestion statistics go to
results/ingestion_stats.json.
"""
import json
import os
import time

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from config import LAKE, RAW, RESULTS, spark_session

CRASH_STRING_COLS = None  # crashes are read as all-string (schema-on-read), typed in clean_fuse


def weather_schema():
    names = ["temperature_2m", "relative_humidity_2m", "dew_point_2m", "precipitation", "rain", "snowfall",
             "snow_depth", "cloud_cover", "wind_speed_10m", "wind_gusts_10m", "weather_code", "is_day"]
    return StructType([StructField("time", StringType())] + [StructField(n, DoubleType()) for n in names])


def congestion_schema():
    return StructType([StructField("region_id", StringType()), StructField("day", StringType()),
                       StructField("hour", StringType()), StructField("mean_speed", DoubleType()),
                       StructField("buses", DoubleType()), StructField("reads", DoubleType()),
                       StructField("n_estimates", DoubleType())])


def ingest(spark):
    stats = {}
    spark.sql("CREATE DATABASE IF NOT EXISTS urban_mobility")

    # ---- crashes: schema-on-read (all strings) so that no record is lost at ingestion time
    t = time.time()
    cr = (spark.read.option("header", True).option("multiLine", True).option("escape", '"')
          .csv(os.path.join(RAW, "crashes", "crashes_*.csv"))
          .withColumn("_source", F.lit("chicago_crashes_85ca-t3if"))
          .withColumn("_file", F.regexp_extract(F.input_file_name(), r"crashes_(\d{4}-\d{2})\.csv", 1))
          .withColumn("_ingested_at", F.current_timestamp())
          .withColumn("year", F.substring("crash_date", 1, 4).cast("int")))
    (cr.write.mode("overwrite").partitionBy("year").format("parquet")
     .option("path", os.path.join(LAKE, "bronze", "crashes")).saveAsTable("urban_mobility.crashes_raw"))
    n = spark.table("urban_mobility.crashes_raw").count()
    stats["crashes_raw"] = {"rows": n, "columns": len(cr.columns), "seconds": round(time.time() - t, 1)}

    # ---- weather (Open-Meteo ERA5, hourly)
    t = time.time()
    w = (spark.read.option("header", True).schema(weather_schema()).csv(os.path.join(RAW, "weather", "*.csv"))
         .withColumn("_source", F.lit("open-meteo_era5")))
    w.write.mode("overwrite").format("parquet").option("path", os.path.join(LAKE, "bronze", "weather_hourly")) \
        .saveAsTable("urban_mobility.weather_hourly_raw")
    stats["weather_hourly_raw"] = {"rows": spark.table("urban_mobility.weather_hourly_raw").count(),
                                   "seconds": round(time.time() - t, 1)}

    # ---- congestion (CTA bus GPS, region x hour aggregates)
    t = time.time()
    c = (spark.read.option("header", True).schema(congestion_schema())
         .csv(os.path.join(RAW, "congestion", "congestion_hourly_*.csv"))
         .withColumn("_source", F.lit("chicago_traffic_tracker_kf7e-cur8")))
    c.write.mode("overwrite").format("parquet").option("path", os.path.join(LAKE, "bronze", "congestion_hourly")) \
        .saveAsTable("urban_mobility.congestion_hourly_raw")
    regions = spark.read.option("header", True).option("inferSchema", True).csv(
        os.path.join(RAW, "congestion", "regions.csv"))
    regions.write.mode("overwrite").format("parquet").option("path", os.path.join(LAKE, "bronze", "regions")) \
        .saveAsTable("urban_mobility.congestion_regions")
    stats["congestion_hourly_raw"] = {"rows": spark.table("urban_mobility.congestion_hourly_raw").count(),
                                      "regions": regions.count(), "seconds": round(time.time() - t, 1)}

    raw_bytes = sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(RAW) for f in fs if f.endswith(".csv"))
    lake_bytes = sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(os.path.join(LAKE, "bronze"))
                     for f in fs if f.endswith(".parquet"))
    stats["raw_csv_MB"], stats["bronze_parquet_MB"] = round(raw_bytes / 1e6, 1), round(lake_bytes / 1e6, 1)
    return stats


def main():
    spark = spark_session("UARA-ingest")
    t0 = time.time()
    stats = ingest(spark)
    stats["total_seconds"] = round(time.time() - t0, 1)
    os.makedirs(RESULTS, exist_ok=True)
    with open(os.path.join(RESULTS, "ingestion_stats.json"), "w") as f:
        json.dump(stats, f, indent=2)
    print(json.dumps(stats, indent=2))
    spark.sql("SHOW TABLES IN urban_mobility").show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
