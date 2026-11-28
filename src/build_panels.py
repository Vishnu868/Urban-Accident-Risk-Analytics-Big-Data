"""Gold layer: spatio-temporal risk panels built from the fused silver tables.

    python src/build_panels.py

region_hour_panel : 29 congestion regions x every hour (2018-04 .. 2025-12)
    y = crashes in the region-hour; features = calendar, ERA5 weather (nowcast), CTA bus-GPS speed in
    the previous hour and its ratio to typical, lagged crash counts (previous 1 h / 24 h / 7 days),
    and the region x hour-of-week training-period mean (the seasonal baseline).
cell_day_panel    : ~1 km grid cells (any crash in 2019-2023) x every day (2018-07 .. 2025-12)
    y = crashes in the cell-day; features = calendar, daily weather, lagged counts (1, 7, 28, 91, 365
    days, all strictly before the day) and the training-period cell rate.
All lag features look only into the past, so the panels can be split by time without leakage.
"""
import os
import time

from pyspark.sql import Window
from pyspark.sql import functions as F

from config import LAKE, STUDY_START, TRAIN_END, spark_session


def us_holidays(spark, years=range(2018, 2026)):
    """Main US federal holidays (fixed + floating), returned as a one-column DataFrame of dates."""
    import calendar
    import datetime as dt

    def nth(y, m, wd, n):
        days = [d for d in range(1, calendar.monthrange(y, m)[1] + 1) if dt.date(y, m, d).weekday() == wd]
        return dt.date(y, m, days[n])
    out = []
    for y in years:
        out += [dt.date(y, 1, 1), dt.date(y, 7, 4), dt.date(y, 11, 11), dt.date(y, 12, 25), dt.date(y, 12, 31),
                nth(y, 1, 0, 2), nth(y, 2, 0, 2), nth(y, 5, 0, -1), nth(y, 9, 0, 0), nth(y, 10, 0, 1),
                nth(y, 11, 3, 3), nth(y, 11, 3, 3) + dt.timedelta(days=1)]
        if y >= 2021:
            out.append(dt.date(y, 6, 19))
    return spark.createDataFrame([(d,) for d in sorted(set(out))], "day date")


def save(df, name):
    df.write.mode("overwrite").format("parquet").option("path", os.path.join(LAKE, "gold", name)) \
        .saveAsTable(f"urban_mobility.{name}")


def region_hour(spark, crashes, hol):
    weather = spark.table("urban_mobility.weather_hourly")
    cong = spark.table("urban_mobility.congestion_hourly")
    typ = spark.table("urban_mobility.congestion_typical")
    regions = spark.table("urban_mobility.congestion_regions").select(F.col("region_id").cast("int"))
    hours = spark.sql("SELECT explode(sequence(timestamp'2018-04-01 00:00:00', timestamp'2025-12-31 23:00:00', "
                      "interval 1 hour)) AS hour_ts").distinct()
    grid = regions.crossJoin(hours)
    y = (crashes.where("region_id IS NOT NULL").groupBy("region_id", "hour_ts")
         .agg(F.count("*").alias("y"), F.sum("label_injury").alias("y_injury")))
    p = (grid.join(y, ["region_id", "hour_ts"], "left").fillna(0, ["y", "y_injury"])
         .withColumn("hour", F.hour("hour_ts")).withColumn("dow", F.dayofweek("hour_ts"))
         .withColumn("month", F.month("hour_ts")).withColumn("year", F.year("hour_ts"))
         .withColumn("day", F.to_date("hour_ts")).withColumn("is_weekend", F.col("dow").isin(1, 7).cast("int"))
         .withColumn("how", (F.col("dow") - 1) * 24 + F.col("hour")))
    p = p.join(F.broadcast(hol.withColumn("holiday", F.lit(1))), "day", "left").fillna(0, ["holiday"])
    wcols = ["hour_ts", "temp_c", "rh", "precipitation", "precip_3h", "snowfall", "snow_3h", "snow_depth",
             "cloud_cover", "wind_kmh", "gust_kmh", "is_day", "fog", "wet", "snowing"]
    p = p.join(F.broadcast(weather.select(*wcols)), "hour_ts", "left")
    prev = cong.select("region_id", (F.col("hour_ts") + F.expr("INTERVAL 1 HOUR")).alias("hour_ts"),
                       F.col("speed").alias("speed_prev_h"), F.col("bus_count").alias("buses_prev_h"))
    p = (p.join(prev, ["region_id", "hour_ts"], "left").join(F.broadcast(typ), ["region_id", "dow", "hour"], "left")
         .withColumn("speed_missing", F.col("speed_prev_h").isNull().cast("int"))
         .withColumn("speed_prev_h", F.coalesce("speed_prev_h", "speed_typical"))
         .withColumn("speed_ratio", F.col("speed_prev_h") / F.col("speed_typical"))
         .fillna(0.0, ["buses_prev_h"]))
    # lagged counts (strictly past) - range windows over epoch seconds
    t = F.col("hour_ts").cast("long")
    w = Window.partitionBy("region_id").orderBy(t)
    p = (p.withColumn("y_lag1h", F.sum("y").over(w.rangeBetween(-3600, -3600)))
         .withColumn("y_prev24h", F.sum("y").over(w.rangeBetween(-86400, -1)))
         .withColumn("y_prev7d", F.sum("y").over(w.rangeBetween(-7 * 86400, -1)))
         .fillna(0, ["y_lag1h", "y_prev24h", "y_prev7d"]))
    # seasonal baseline: region x hour-of-week mean over the training period only
    base = (p.where((F.col("hour_ts") >= F.lit(STUDY_START).cast("timestamp")) &
                    (F.col("hour_ts") <= F.lit(TRAIN_END + " 23:59:59").cast("timestamp")))
            .groupBy("region_id", "how").agg(F.avg("y").alias("hist_rate_how")))
    rate = (p.where((F.col("hour_ts") >= F.lit(STUDY_START).cast("timestamp")) &
                    (F.col("hour_ts") <= F.lit(TRAIN_END + " 23:59:59").cast("timestamp")))
            .groupBy("region_id").agg(F.avg("y").alias("hist_rate_region")))
    p = p.join(F.broadcast(base), ["region_id", "how"], "left").join(F.broadcast(rate), "region_id", "left")
    return p.where(F.col("hour_ts") >= F.lit("2018-04-08").cast("timestamp"))


def cell_day(spark, crashes, hol):
    weather = spark.table("urban_mobility.weather_hourly")
    daily_w = (weather.groupBy(F.to_date("hour_ts").alias("day"))
               .agg(F.sum("precipitation").alias("precip_day"), F.sum("snowfall").alias("snow_day"),
                    F.min("temp_c").alias("tmin"), F.max("temp_c").alias("tmax"),
                    F.max("gust_kmh").alias("gust_max"), F.max("snow_depth").alias("snow_depth"),
                    F.sum("fog").alias("fog_hours")))
    geo = crashes.where("geo_valid = 1")
    train_cells = (geo.where((F.col("crash_day") >= F.lit(STUDY_START).cast("date")) &
                             (F.col("crash_day") <= F.lit(TRAIN_END).cast("date")))
                   .groupBy("cell_id", "cell_row", "cell_col")
                   .agg(F.count("*").alias("train_crashes"), F.avg("label_injury").alias("train_injury_rate")))
    n_train_days = spark.sql(f"SELECT datediff(date'{TRAIN_END}', date'{STUDY_START}') + 1 AS n").first()["n"]
    train_cells = train_cells.withColumn("hist_rate_cell", F.col("train_crashes") / F.lit(n_train_days))
    days = spark.sql("SELECT explode(sequence(date'2018-01-01', date'2025-12-31', interval 1 day)) AS day")
    y = geo.groupBy("cell_id", F.col("crash_day").alias("day")).agg(F.count("*").alias("y"),
                                                                    F.sum("label_injury").alias("y_injury"))
    p = (train_cells.crossJoin(days).join(y, ["cell_id", "day"], "left").fillna(0, ["y", "y_injury"]))
    d = F.datediff("day", F.lit("2018-01-01").cast("date"))
    w = Window.partitionBy("cell_id").orderBy(d)
    for name, k in [("y_lag1", 1), ("y_prev7", 7), ("y_prev28", 28), ("y_prev91", 91), ("y_prev365", 365)]:
        p = p.withColumn(name, F.sum("y").over(w.rangeBetween(-k, -1)))
    p = p.fillna(0, ["y_lag1", "y_prev7", "y_prev28", "y_prev91", "y_prev365"])
    # spatial lag: crashes in the 8 neighbouring cells over the previous 28 days
    nb = p.select("cell_row", "cell_col", "day", "y_prev28")
    shifts = [(dr, dc) for dr in (-1, 0, 1) for dc in (-1, 0, 1) if (dr, dc) != (0, 0)]
    sh = None
    for dr, dc in shifts:
        s = nb.select((F.col("cell_row") - dr).alias("cell_row"), (F.col("cell_col") - dc).alias("cell_col"),
                      "day", F.col("y_prev28").alias("v"))
        sh = s if sh is None else sh.unionByName(s)
    sh = sh.groupBy("cell_row", "cell_col", "day").agg(F.sum("v").alias("nbr_prev28"))
    p = (p.join(sh, ["cell_row", "cell_col", "day"], "left").fillna(0, ["nbr_prev28"])
         .withColumn("dow", F.dayofweek("day")).withColumn("month", F.month("day"))
         .withColumn("year", F.year("day")).withColumn("is_weekend", F.col("dow").isin(1, 7).cast("int"))
         .join(F.broadcast(hol.withColumn("holiday", F.lit(1))), "day", "left").fillna(0, ["holiday"])
         .join(F.broadcast(daily_w), "day", "left"))
    return p.where(F.col("day") >= F.lit("2019-01-01").cast("date"))


def main():
    spark = spark_session("UARA-gold-panels")
    t0 = time.time()
    crashes = spark.table("urban_mobility.crashes_clean")
    hol = us_holidays(spark)
    save(region_hour(spark, crashes, hol), "region_hour_panel")
    rh = spark.table("urban_mobility.region_hour_panel")
    print(f"region_hour_panel: {rh.count():,} rows, mean y = {rh.agg(F.avg('y')).first()[0]:.4f}"
          f"  ({time.time() - t0:.0f}s)")
    save(cell_day(spark, crashes, hol), "cell_day_panel")
    cd = spark.table("urban_mobility.cell_day_panel")
    print(f"cell_day_panel: {cd.count():,} rows, cells = {cd.select('cell_id').distinct().count()}, "
          f"P(y>0) = {cd.agg(F.avg((F.col('y') > 0).cast('int'))).first()[0]:.4f}  ({time.time() - t0:.0f}s)")
    spark.stop()


if __name__ == "__main__":
    main()
