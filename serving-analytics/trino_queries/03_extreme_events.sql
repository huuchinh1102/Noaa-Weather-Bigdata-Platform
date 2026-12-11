-- =============================================================================
-- Mandatory Analytics Query 03: Extreme Weather Event Frequency Analysis
-- Engine : Trino 464 (Catalog: iceberg)
-- Sources: iceberg.silver.weather_observations + iceberg.gold.station_climatology_baseline
--          & iceberg.gold.extreme_events_summary
-- Contract: docs/INTERFACE_CONTRACT.md (Section 4.2.5 & Section 5)
--
-- Locked Thresholds:
--   * heat_extreme : temperature_c >= 35.0 OR (baseline_years_count >= 5 AND temperature_c >= p95_temp_c)
--   * cold_extreme : temperature_c <= -20.0 OR (baseline_years_count >= 5 AND temperature_c <= p05_temp_c)
--   * high_wind    : wind_speed_ms >= 17.2 (Gale >= Beaufort 8)
--   * heavy_precip : precip_rate_mm_hr >= 10.0 OR (precip_period_hours = 24 AND precip_depth_mm >= 50.0)
-- =============================================================================

-- 3A. Distributed Silver + Climatology Baseline Scan: Extreme Frequency by Year, Season & Region
SELECT
    w.obs_year,
    w.obs_season,
    w.region,
    COUNT(*) AS total_qc_valid_obs,
    COUNT(DISTINCT w.station_id) AS active_stations,
    COUNT(*) FILTER (
        WHERE w.temperature_c IS NOT NULL
          AND (
              w.temperature_c >= 35.0
              OR (b.baseline_years_count >= 5 AND b.p95_temp_c IS NOT NULL AND w.temperature_c >= b.p95_temp_c)
          )
    ) AS heat_extreme_count,
    COUNT(*) FILTER (
        WHERE w.temperature_c IS NOT NULL
          AND (
              w.temperature_c <= -20.0
              OR (b.baseline_years_count >= 5 AND b.p05_temp_c IS NOT NULL AND w.temperature_c <= b.p05_temp_c)
          )
    ) AS cold_extreme_count,
    COUNT(*) FILTER (
        WHERE w.wind_speed_ms IS NOT NULL
          AND w.wind_speed_ms >= 17.2
    ) AS high_wind_count,
    COUNT(*) FILTER (
        WHERE (w.precip_rate_mm_hr IS NOT NULL AND w.precip_rate_mm_hr >= 10.0)
           OR (w.precip_period_hours = 24 AND w.precip_depth_mm IS NOT NULL AND w.precip_depth_mm >= 50.0)
    ) AS heavy_precip_count,
    ROUND(
        10000.0 * CAST(
            COUNT(*) FILTER (
                WHERE w.temperature_c >= 35.0
                   OR (b.baseline_years_count >= 5 AND b.p95_temp_c IS NOT NULL AND w.temperature_c >= b.p95_temp_c)
            ) AS DOUBLE
        ) / NULLIF(COUNT(*) FILTER (WHERE w.temperature_c IS NOT NULL), 0),
        2
    ) AS heat_extremes_per_10k_obs,
    ROUND(
        10000.0 * CAST(
            COUNT(*) FILTER (WHERE w.wind_speed_ms >= 17.2) AS DOUBLE
        ) / NULLIF(COUNT(*) FILTER (WHERE w.wind_speed_ms IS NOT NULL), 0),
        2
    ) AS high_wind_per_10k_obs
FROM iceberg.silver.weather_observations w
LEFT JOIN iceberg.gold.station_climatology_baseline b
    ON w.station_id = b.station_id
   AND w.obs_month = b.obs_month
GROUP BY w.obs_year, w.obs_season, w.region
ORDER BY w.obs_year DESC, w.obs_season, w.region;

-- 3B. Top Spatial Geohash Hotspots for Multi-Hazard Extreme Events (Gold Summary)
SELECT
    e.region,
    e.geohash_4,
    SUM(e.heat_extreme_count) AS total_heat_extremes,
    SUM(e.cold_extreme_count) AS total_cold_extremes,
    SUM(e.high_wind_count) AS total_high_wind_events,
    SUM(e.heavy_precip_count) AS total_heavy_precip_events,
    SUM(
        e.heat_extreme_count
        + e.cold_extreme_count
        + e.high_wind_count
        + e.heavy_precip_count
    ) AS combined_extreme_events
FROM iceberg.gold.extreme_events_summary e
GROUP BY e.region, e.geohash_4
ORDER BY combined_extreme_events DESC
LIMIT 100;
