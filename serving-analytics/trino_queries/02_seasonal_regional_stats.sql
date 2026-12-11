-- =============================================================================
-- Mandatory Analytics Query 02: Seasonal Statistics & Macro-Region Comparison
-- Engine : Trino 464 (Catalog: iceberg)
-- Sources: iceberg.silver.weather_observations & iceberg.gold.seasonal_regional_stats
-- Contract: docs/INTERFACE_CONTRACT.md (Section 4.1, 4.2.2 & Section 5)
-- =============================================================================

-- 2A. Full Distributed Scan on Silver Observations by Year, Meteorological Season & Region
SELECT
    obs_year,
    obs_season,
    region,
    COUNT(DISTINCT station_id) AS active_stations,
    COUNT(*) AS obs_count,
    ROUND(AVG(temperature_c), 2) AS avg_temp_c,
    ROUND(approx_percentile(temperature_c, 0.05), 2) AS p05_temp_c,
    ROUND(approx_percentile(temperature_c, 0.95), 2) AS p95_temp_c,
    ROUND(
        approx_percentile(temperature_c, 0.95) - approx_percentile(temperature_c, 0.05),
        2
    ) AS temp_p95_p05_spread_c,
    ROUND(AVG(precip_rate_mm_hr), 4) AS avg_precip_rate_mm_hr,
    ROUND(AVG(wind_speed_ms), 2) AS avg_wind_ms,
    ROUND(AVG(sea_level_pressure_hpa), 2) AS avg_slp_hpa
FROM iceberg.silver.weather_observations
GROUP BY obs_year, obs_season, region
ORDER BY
    obs_year DESC,
    CASE obs_season
        WHEN 'DJF' THEN 1
        WHEN 'MAM' THEN 2
        WHEN 'JJA' THEN 3
        WHEN 'SON' THEN 4
        ELSE 5
    END,
    region;

-- 2B. Cross-Layer Reconciliation: Live Silver Aggregation vs Materialized Gold Table
WITH silver_live AS (
    SELECT
        obs_year,
        obs_season,
        region,
        COUNT(DISTINCT station_id) AS silver_stations,
        COUNT(*) AS silver_obs_count,
        AVG(temperature_c) AS silver_avg_temp_c,
        AVG(precip_rate_mm_hr) AS silver_avg_precip_rate,
        AVG(wind_speed_ms) AS silver_avg_wind_ms
    FROM iceberg.silver.weather_observations
    GROUP BY obs_year, obs_season, region
)
SELECT
    s.obs_year,
    s.obs_season,
    s.region,
    s.silver_obs_count,
    g.obs_count AS gold_obs_count,
    (s.silver_obs_count - g.obs_count) AS obs_count_delta,
    ROUND(s.silver_avg_temp_c, 3) AS silver_avg_temp_c,
    ROUND(g.avg_temp_c, 3) AS gold_avg_temp_c,
    ROUND(ABS(s.silver_avg_temp_c - g.avg_temp_c), 6) AS abs_temp_diff_c,
    ROUND(s.silver_avg_wind_ms, 3) AS silver_avg_wind_ms,
    ROUND(g.avg_wind_ms, 3) AS gold_avg_wind_ms
FROM silver_live s
INNER JOIN iceberg.gold.seasonal_regional_stats g
    ON s.obs_year = g.obs_year
   AND s.obs_season = g.obs_season
   AND s.region = g.region
ORDER BY s.obs_year DESC, s.obs_season, s.region;
