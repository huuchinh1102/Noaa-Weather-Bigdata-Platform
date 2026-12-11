-- =============================================================================
-- Experiment 2 Support: Trino EXPLAIN ANALYZE across 4 Iceberg Partition Layouts
-- Engine : Trino 464 (Catalog: iceberg, Schema: exp)
-- Tables :
--   1. iceberg.exp.obs_part_ym            PARTITIONED BY (obs_year, obs_month)
--   2. iceberg.exp.obs_part_ym_region     PARTITIONED BY (obs_year, obs_month, region)
--   3. iceberg.exp.obs_part_ym_spatial    PARTITIONED BY (obs_year, obs_month, truncate(2, geohash_4))
--   4. iceberg.exp.obs_overpartitioned    PARTITIONED BY (obs_year, obs_month, obs_date, country_code)
-- =============================================================================

-- Layout 1: Baseline Temporal Partitioning (obs_year, obs_month)
EXPLAIN ANALYZE
SELECT
    obs_year,
    obs_month,
    region,
    COUNT(*) AS obs_count,
    ROUND(AVG(temperature_c), 2) AS avg_temp_c,
    ROUND(MAX(wind_speed_ms), 2) AS max_wind_ms
FROM iceberg.exp.obs_part_ym
WHERE obs_year = 2023
  AND obs_month = 7
  AND region = 'AS'
  AND geohash_4 LIKE 'w7%'
GROUP BY obs_year, obs_month, region;

-- Layout 2: Temporal + Coarse Macro-Region Partitioning (obs_year, obs_month, region)
EXPLAIN ANALYZE
SELECT
    obs_year,
    obs_month,
    region,
    COUNT(*) AS obs_count,
    ROUND(AVG(temperature_c), 2) AS avg_temp_c,
    ROUND(MAX(wind_speed_ms), 2) AS max_wind_ms
FROM iceberg.exp.obs_part_ym_region
WHERE obs_year = 2023
  AND obs_month = 7
  AND region = 'AS'
  AND geohash_4 LIKE 'w7%'
GROUP BY obs_year, obs_month, region;

-- Layout 3: Spatio-Temporal Hidden Partitioning (obs_year, obs_month, truncate(2, geohash_4))
EXPLAIN ANALYZE
SELECT
    obs_year,
    obs_month,
    region,
    COUNT(*) AS obs_count,
    ROUND(AVG(temperature_c), 2) AS avg_temp_c,
    ROUND(MAX(wind_speed_ms), 2) AS max_wind_ms
FROM iceberg.exp.obs_part_ym_spatial
WHERE obs_year = 2023
  AND obs_month = 7
  AND region = 'AS'
  AND geohash_4 LIKE 'w7%'
GROUP BY obs_year, obs_month, region;

-- Layout 4: Over-Partitioned Layout (obs_year, obs_month, obs_date, country_code)
EXPLAIN ANALYZE
SELECT
    obs_year,
    obs_month,
    region,
    COUNT(*) AS obs_count,
    ROUND(AVG(temperature_c), 2) AS avg_temp_c,
    ROUND(MAX(wind_speed_ms), 2) AS max_wind_ms
FROM iceberg.exp.obs_overpartitioned
WHERE obs_year = 2023
  AND obs_month = 7
  AND region = 'AS'
  AND geohash_4 LIKE 'w7%'
GROUP BY obs_year, obs_month, region;
