-- Hive metastore DDL of the urban_mobility data lake, exported by src/export_hive_ddl.py.
-- Tables are created by the Spark jobs (saveAsTable, Parquet); locations are made relative.
-- Layers: *_raw = bronze (ingest.py), clean/fused = silver (clean_fuse.py), *_panel = gold
-- (build_panels.py). Analytic HiveQL lives in hive/queries.sql.

CREATE DATABASE IF NOT EXISTS urban_mobility;

-- crashes_raw: 877,921 rows
CREATE TABLE urban_mobility.crashes_raw (
  crash_record_id STRING,
  crash_date STRING,
  crash_date_est_i STRING,
  posted_speed_limit STRING,
  traffic_control_device STRING,
  device_condition STRING,
  weather_condition STRING,
  lighting_condition STRING,
  first_crash_type STRING,
  trafficway_type STRING,
  lane_cnt STRING,
  alignment STRING,
  roadway_surface_cond STRING,
  road_defect STRING,
  report_type STRING,
  crash_type STRING,
  intersection_related_i STRING,
  hit_and_run_i STRING,
  damage STRING,
  prim_contributory_cause STRING,
  sec_contributory_cause STRING,
  street_name STRING,
  beat_of_occurrence STRING,
  work_zone_i STRING,
  num_units STRING,
  most_severe_injury STRING,
  injuries_total STRING,
  injuries_fatal STRING,
  injuries_incapacitating STRING,
  injuries_non_incapacitating STRING,
  crash_hour STRING,
  crash_day_of_week STRING,
  crash_month STRING,
  latitude STRING,
  longitude STRING,
  _source STRING,
  _file STRING,
  _ingested_at TIMESTAMP,
  year INT)
USING parquet
PARTITIONED BY (year)
LOCATION 'data/lake/bronze/crashes';

-- weather_hourly_raw: 70,128 rows
CREATE TABLE urban_mobility.weather_hourly_raw (
  time STRING,
  temperature_2m DOUBLE,
  relative_humidity_2m DOUBLE,
  dew_point_2m DOUBLE,
  precipitation DOUBLE,
  rain DOUBLE,
  snowfall DOUBLE,
  snow_depth DOUBLE,
  cloud_cover DOUBLE,
  wind_speed_10m DOUBLE,
  wind_gusts_10m DOUBLE,
  weather_code DOUBLE,
  is_day DOUBLE,
  _source STRING)
USING parquet
LOCATION 'data/lake/bronze/weather_hourly';

-- congestion_hourly_raw: 1,715,122 rows
CREATE TABLE urban_mobility.congestion_hourly_raw (
  region_id STRING,
  day STRING,
  hour STRING,
  mean_speed DOUBLE,
  buses DOUBLE,
  reads DOUBLE,
  n_estimates DOUBLE,
  _source STRING)
USING parquet
LOCATION 'data/lake/bronze/congestion_hourly';

-- congestion_regions: 29 rows
CREATE TABLE urban_mobility.congestion_regions (
  region_id INT,
  region STRING,
  west DOUBLE,
  east DOUBLE,
  south DOUBLE,
  north DOUBLE)
USING parquet
LOCATION 'data/lake/bronze/regions';

-- weather_hourly: 70,120 rows
CREATE TABLE urban_mobility.weather_hourly (
  hour_ts TIMESTAMP,
  temp_c DOUBLE,
  rh DOUBLE,
  dew_point_2m DOUBLE,
  precipitation DOUBLE,
  rain DOUBLE,
  snowfall DOUBLE,
  snow_depth DOUBLE,
  cloud_cover DOUBLE,
  wind_kmh DOUBLE,
  gust_kmh DOUBLE,
  weather_code DOUBLE,
  is_day DOUBLE,
  precip_3h DOUBLE,
  snow_3h DOUBLE,
  fog INT,
  wet INT,
  snowing INT)
USING parquet
LOCATION 'data/lake/silver/weather_hourly';

-- congestion_hourly: 1,714,819 rows
CREATE TABLE urban_mobility.congestion_hourly (
  region_id INT,
  hour_ts TIMESTAMP,
  speed DOUBLE,
  bus_count DOUBLE,
  n_estimates DOUBLE)
USING parquet
LOCATION 'data/lake/silver/congestion_hourly';

-- congestion_typical: 4,839 rows
CREATE TABLE urban_mobility.congestion_typical (
  region_id INT,
  dow INT,
  hour INT,
  speed_typical DOUBLE)
USING parquet
LOCATION 'data/lake/silver/congestion_typical';

-- crashes_clean: 877,921 rows
CREATE TABLE urban_mobility.crashes_clean (
  region_id INT,
  dow INT,
  hour INT,
  hour_ts TIMESTAMP,
  crash_id STRING,
  crash_ts TIMESTAMP,
  crash_day DATE,
  month INT,
  lat DOUBLE,
  lng DOUBLE,
  speed_limit INT,
  lane_cnt INT,
  num_units INT,
  weather_condition STRING,
  lighting_condition STRING,
  roadway_surface_cond STRING,
  traffic_control_device STRING,
  device_condition STRING,
  trafficway_type STRING,
  alignment STRING,
  road_defect STRING,
  first_crash_type STRING,
  prim_contributory_cause STRING,
  intersection_related INT,
  hit_and_run INT,
  work_zone INT,
  date_estimated INT,
  street_name STRING,
  beat STRING,
  most_severe_injury STRING,
  crash_type STRING,
  damage STRING,
  injuries_total DOUBLE,
  injuries_fatal DOUBLE,
  injuries_incapacitating DOUBLE,
  injuries_non_incap DOUBLE,
  is_weekend INT,
  geo_valid INT,
  cell_row INT,
  cell_col INT,
  cell_id STRING,
  label_injury INT,
  label_ksi INT,
  temp_c DOUBLE,
  rh DOUBLE,
  precipitation DOUBLE,
  precip_3h DOUBLE,
  snowfall DOUBLE,
  snow_3h DOUBLE,
  snow_depth DOUBLE,
  cloud_cover DOUBLE,
  wind_kmh DOUBLE,
  gust_kmh DOUBLE,
  weather_code DOUBLE,
  is_day DOUBLE,
  fog INT,
  wet INT,
  snowing INT,
  speed_prev_h DOUBLE,
  speed_typical DOUBLE,
  speed_ratio DOUBLE,
  year INT)
USING parquet
PARTITIONED BY (year)
LOCATION 'data/lake/silver/crashes_clean';

-- region_hour_panel: 1,966,229 rows
CREATE TABLE urban_mobility.region_hour_panel (
  region_id INT,
  how INT,
  dow INT,
  hour INT,
  hour_ts TIMESTAMP,
  day DATE,
  y BIGINT,
  y_injury BIGINT,
  month INT,
  year INT,
  is_weekend INT,
  holiday INT,
  temp_c DOUBLE,
  rh DOUBLE,
  precipitation DOUBLE,
  precip_3h DOUBLE,
  snowfall DOUBLE,
  snow_3h DOUBLE,
  snow_depth DOUBLE,
  cloud_cover DOUBLE,
  wind_kmh DOUBLE,
  gust_kmh DOUBLE,
  is_day DOUBLE,
  fog INT,
  wet INT,
  snowing INT,
  speed_prev_h DOUBLE,
  buses_prev_h DOUBLE,
  speed_typical DOUBLE,
  speed_missing INT,
  speed_ratio DOUBLE,
  y_lag1h BIGINT,
  y_prev24h BIGINT,
  y_prev7d BIGINT,
  hist_rate_how DOUBLE,
  hist_rate_region DOUBLE)
USING parquet
LOCATION 'data/lake/gold/region_hour_panel';

-- cell_day_panel: 1,697,848 rows
CREATE TABLE urban_mobility.cell_day_panel (
  day DATE,
  cell_row INT,
  cell_col INT,
  cell_id STRING,
  train_crashes BIGINT,
  train_injury_rate DOUBLE,
  hist_rate_cell DOUBLE,
  y BIGINT,
  y_injury BIGINT,
  y_lag1 BIGINT,
  y_prev7 BIGINT,
  y_prev28 BIGINT,
  y_prev91 BIGINT,
  y_prev365 BIGINT,
  nbr_prev28 BIGINT,
  dow INT,
  month INT,
  year INT,
  is_weekend INT,
  holiday INT,
  precip_day DOUBLE,
  snow_day DOUBLE,
  tmin DOUBLE,
  tmax DOUBLE,
  gust_max DOUBLE,
  snow_depth DOUBLE,
  fog_hours BIGINT)
USING parquet
LOCATION 'data/lake/gold/cell_day_panel';
