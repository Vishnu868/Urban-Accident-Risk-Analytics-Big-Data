-- HiveQL analytics over the urban_mobility data lake.
-- Executed by src/eda.py through Spark SQL with Hive support (each block is saved to
-- results/eda/<name>.csv). Blocks are separated by "-- name: <name>" lines.

-- name: yearly_summary
SELECT year,
       COUNT(*)                               AS crashes,
       SUM(label_injury)                      AS injury_crashes,
       ROUND(AVG(label_injury), 4)            AS injury_rate,
       SUM(label_ksi)                         AS ksi_crashes,
       SUM(COALESCE(injuries_fatal, 0))       AS fatalities,
       ROUND(AVG(geo_valid), 4)               AS geocoded_share
FROM urban_mobility.crashes_clean
WHERE year BETWEEN 2019 AND 2025
GROUP BY year ORDER BY year;

-- name: hour_by_dow
SELECT dow, hour, COUNT(*) AS crashes, ROUND(AVG(label_injury), 4) AS injury_rate
FROM urban_mobility.crashes_clean
WHERE year BETWEEN 2019 AND 2025
GROUP BY dow, hour ORDER BY dow, hour;

-- name: monthly_series
SELECT date_format(crash_ts, 'yyyy-MM') AS month, COUNT(*) AS crashes, SUM(label_injury) AS injury_crashes,
       SUM(label_ksi) AS ksi_crashes
FROM urban_mobility.crashes_clean
WHERE year BETWEEN 2019 AND 2025
GROUP BY date_format(crash_ts, 'yyyy-MM') ORDER BY month;

-- name: weather_exposure_rate
-- crash rate per hour of exposure in each ERA5 weather state (exposure = hours in that state)
WITH w AS (
  SELECT hour_ts,
         CASE WHEN snowfall > 0 THEN 'snow'
              WHEN precipitation >= 2.5 THEN 'heavy_rain'
              WHEN precipitation > 0.1 THEN 'light_rain'
              WHEN fog = 1 THEN 'fog'
              ELSE 'dry' END AS state
  FROM urban_mobility.weather_hourly
  WHERE hour_ts >= timestamp'2019-01-01 00:00:00' AND hour_ts < timestamp'2026-01-01 00:00:00'),
c AS (
  SELECT hour_ts, COUNT(*) AS n, SUM(label_injury) AS inj, SUM(label_ksi) AS ksi
  FROM urban_mobility.crashes_clean WHERE year BETWEEN 2019 AND 2025 GROUP BY hour_ts)
SELECT w.state, COUNT(*) AS hours, SUM(COALESCE(c.n, 0)) AS crashes,
       ROUND(SUM(COALESCE(c.n, 0)) / COUNT(*), 3) AS crashes_per_hour,
       ROUND(SUM(COALESCE(c.inj, 0)) / COUNT(*), 4) AS injury_crashes_per_hour,
       ROUND(SUM(COALESCE(c.inj, 0)) / SUM(COALESCE(c.n, 0)), 4) AS injury_share,
       SUM(COALESCE(c.ksi, 0)) AS ksi_crashes
FROM w LEFT JOIN c ON w.hour_ts = c.hour_ts
GROUP BY w.state ORDER BY crashes_per_hour DESC;

-- name: weather_by_hour_exposure
-- same, controlled for time of day (dry vs wet vs snow, per hour of day)
WITH w AS (
  SELECT hour_ts, hour(hour_ts) AS hr,
         CASE WHEN snowfall > 0 THEN 'snow' WHEN precipitation > 0.1 THEN 'rain' ELSE 'dry' END AS state
  FROM urban_mobility.weather_hourly
  WHERE hour_ts >= timestamp'2019-01-01 00:00:00' AND hour_ts < timestamp'2026-01-01 00:00:00'),
c AS (SELECT hour_ts, COUNT(*) AS n FROM urban_mobility.crashes_clean WHERE year BETWEEN 2019 AND 2025 GROUP BY hour_ts)
SELECT hr AS hour, state, COUNT(*) AS hours, ROUND(SUM(COALESCE(n, 0)) / COUNT(*), 3) AS crashes_per_hour
FROM w LEFT JOIN c ON w.hour_ts = c.hour_ts GROUP BY hr, state ORDER BY hr, state;

-- name: temperature_band_rate
WITH w AS (
  SELECT hour_ts, CAST(FLOOR(temp_c / 5) * 5 AS INT) AS t_band
  FROM urban_mobility.weather_hourly
  WHERE hour_ts >= timestamp'2019-01-01 00:00:00' AND hour_ts < timestamp'2026-01-01 00:00:00'),
c AS (SELECT hour_ts, COUNT(*) AS n FROM urban_mobility.crashes_clean WHERE year BETWEEN 2019 AND 2025 GROUP BY hour_ts)
SELECT t_band, COUNT(*) AS hours, ROUND(SUM(COALESCE(n, 0)) / COUNT(*), 3) AS crashes_per_hour
FROM w LEFT JOIN c ON w.hour_ts = c.hour_ts GROUP BY t_band ORDER BY t_band;

-- name: police_weather_condition
SELECT weather_condition, COUNT(*) AS crashes, ROUND(AVG(label_injury), 4) AS injury_rate,
       ROUND(AVG(label_ksi), 5) AS ksi_rate
FROM urban_mobility.crashes_clean WHERE year BETWEEN 2019 AND 2025
GROUP BY weather_condition ORDER BY crashes DESC;

-- name: lighting_condition
SELECT lighting_condition, COUNT(*) AS crashes, ROUND(AVG(label_injury), 4) AS injury_rate,
       ROUND(AVG(label_ksi), 5) AS ksi_rate
FROM urban_mobility.crashes_clean WHERE year BETWEEN 2019 AND 2025
GROUP BY lighting_condition ORDER BY crashes DESC;

-- name: speed_limit
SELECT speed_limit, COUNT(*) AS crashes, ROUND(AVG(label_injury), 4) AS injury_rate,
       ROUND(AVG(label_ksi), 5) AS ksi_rate
FROM urban_mobility.crashes_clean WHERE year BETWEEN 2019 AND 2025 AND speed_limit IS NOT NULL
GROUP BY speed_limit HAVING COUNT(*) >= 500 ORDER BY speed_limit;

-- name: crash_type
SELECT first_crash_type, COUNT(*) AS crashes, ROUND(AVG(label_injury), 4) AS injury_rate,
       ROUND(AVG(label_ksi), 5) AS ksi_rate
FROM urban_mobility.crashes_clean WHERE year BETWEEN 2019 AND 2025
GROUP BY first_crash_type ORDER BY crashes DESC;

-- name: primary_cause
SELECT prim_contributory_cause, COUNT(*) AS crashes, ROUND(AVG(label_injury), 4) AS injury_rate
FROM urban_mobility.crashes_clean WHERE year BETWEEN 2019 AND 2025
GROUP BY prim_contributory_cause ORDER BY crashes DESC LIMIT 20;

-- name: road_surface
SELECT roadway_surface_cond, COUNT(*) AS crashes, ROUND(AVG(label_injury), 4) AS injury_rate
FROM urban_mobility.crashes_clean WHERE year BETWEEN 2019 AND 2025
GROUP BY roadway_surface_cond ORDER BY crashes DESC;

-- name: top_streets
SELECT street_name, COUNT(*) AS crashes, SUM(label_injury) AS injury_crashes, SUM(label_ksi) AS ksi_crashes
FROM urban_mobility.crashes_clean WHERE year BETWEEN 2019 AND 2025 AND street_name IS NOT NULL
GROUP BY street_name ORDER BY crashes DESC LIMIT 20;

-- name: congestion_decile_rate
-- crash rate per region-hour by decile of the previous-hour bus-GPS speed ratio (observed / typical)
WITH p AS (
  SELECT y, speed_ratio, NTILE(10) OVER (ORDER BY speed_ratio) AS decile
  FROM urban_mobility.region_hour_panel
  WHERE speed_missing = 0 AND year BETWEEN 2019 AND 2025)
SELECT decile, ROUND(MIN(speed_ratio), 3) AS ratio_min, ROUND(MAX(speed_ratio), 3) AS ratio_max,
       COUNT(*) AS region_hours, ROUND(AVG(y), 4) AS crashes_per_region_hour
FROM p GROUP BY decile ORDER BY decile;

-- name: region_summary
SELECT r.region_id, r.region, COUNT(c.crash_id) AS crashes, ROUND(AVG(c.label_injury), 4) AS injury_rate,
       ROUND(AVG(c.speed_prev_h), 2) AS mean_bus_speed_mph
FROM urban_mobility.congestion_regions r
LEFT JOIN urban_mobility.crashes_clean c ON c.region_id = r.region_id AND c.year BETWEEN 2019 AND 2025
GROUP BY r.region_id, r.region ORDER BY crashes DESC;

-- name: data_quality
SELECT COUNT(*) AS rows,
       SUM(CASE WHEN geo_valid = 0 THEN 1 ELSE 0 END) AS not_geocoded,
       SUM(CASE WHEN region_id IS NULL AND geo_valid = 1 THEN 1 ELSE 0 END) AS outside_traffic_regions,
       SUM(CASE WHEN speed_limit IS NULL THEN 1 ELSE 0 END) AS speed_limit_invalid,
       SUM(CASE WHEN weather_condition = 'UNKNOWN' THEN 1 ELSE 0 END) AS weather_unknown,
       SUM(CASE WHEN lighting_condition = 'UNKNOWN' THEN 1 ELSE 0 END) AS lighting_unknown,
       SUM(CASE WHEN label_injury IS NULL THEN 1 ELSE 0 END) AS injury_missing,
       SUM(date_estimated) AS date_estimated,
       SUM(CASE WHEN speed_prev_h IS NULL AND region_id IS NOT NULL THEN 1 ELSE 0 END) AS congestion_missing
FROM urban_mobility.crashes_clean WHERE year BETWEEN 2019 AND 2025;
