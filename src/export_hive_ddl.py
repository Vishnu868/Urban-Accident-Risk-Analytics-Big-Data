"""Export the DDL of every table in the Hive metastore to hive/schema.sql (plus row counts).

    python src/export_hive_ddl.py
"""
import os

from config import ROOT, spark_session


def main():
    spark = spark_session("UARA-ddl")
    tables = [r.tableName for r in spark.sql("SHOW TABLES IN urban_mobility").collect()]
    order = ["crashes_raw", "weather_hourly_raw", "congestion_hourly_raw", "congestion_regions", "weather_hourly",
             "congestion_hourly", "congestion_typical", "crashes_clean", "region_hour_panel", "cell_day_panel"]
    tables = [t for t in order if t in tables] + [t for t in tables if t not in order]
    lines = ["-- Hive metastore DDL of the urban_mobility data lake, exported by src/export_hive_ddl.py.",
             "-- Tables are created by the Spark jobs (saveAsTable, Parquet); locations are made relative.",
             "-- Layers: *_raw = bronze (ingest.py), clean/fused = silver (clean_fuse.py), *_panel = gold",
             "-- (build_panels.py). Analytic HiveQL lives in hive/queries.sql.", "",
             "CREATE DATABASE IF NOT EXISTS urban_mobility;", ""]
    for t in tables:
        ddl = spark.sql(f"SHOW CREATE TABLE urban_mobility.{t}").first()[0]
        ddl = ddl.replace("spark_catalog.", "").replace(f"file:{os.path.join(ROOT, 'data')}", "data")
        n = spark.table(f"urban_mobility.{t}").count()
        lines += [f"-- {t}: {n:,} rows", ddl.strip() + ";", ""]
    with open(os.path.join(ROOT, "hive", "schema.sql"), "w") as f:
        f.write("\n".join(lines))
    print(f"exported {len(tables)} tables")
    spark.stop()


if __name__ == "__main__":
    main()
