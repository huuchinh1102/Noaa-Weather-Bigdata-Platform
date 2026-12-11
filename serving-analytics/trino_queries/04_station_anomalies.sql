-- =============================================================================
-- Mandatory Analytics Query 04: Station-Level Climatological Anomaly Detection
-- Engine : Trino 464 (Catalog: iceberg)
-- Sources: iceberg.gold.station_anomalies + iceberg.silver.stations
--          + iceberg.gold.station_climatology_baseline
-- Contract: docs/INTERFACE_CONTRACT.md (Section 4.2.4 & Section 5)
--
-- Locked Formula:
--   * temp_delta_c = avg_temp_c - baseline_mean_temp_c
--   * temp_z_score = (avg_temp_c - baseline_mean_temp_c) / stddev_temp_c
--   * is_anomaly   = (ABS(temp_z_score) >= 2.0) with baseline_years_count >= 5 AND stddev_temp_c > 0.1
-- =============================================================================

-- 4A. Top Ranked Station-Month Temperature Anomalies Globally & per Region
SELECT
    a.station_id,
    s.station_name,
    s.country_code,
    a.region,
    a.geohash_4,
    ROUND(a.latitude, 4) AS latitude,
    ROUND(a.longitude, 4) AS longitude,
    s.elevation_m,
    a.obs_year,
    a.obs_month,
    b.baseline_years_count,
    ROUND(a.avg_temp_c, 2) AS avg_temp_c,
    ROUND(a.baseline_mean_temp_c, 2) AS baseline_mean_temp_c,
    ROUND(b.stddev_temp_c, 3) AS baseline_stddev_c,
    ROUND(a.temp_delta_c, 2) AS temp_delta_c,
    ROUND(a.temp_z_score, 3) AS temp_z_score,
    CASE
        WHEN a.temp_z_score >= 3.0  THEN 'EXTREME_WARM_ANOMALY (>= +3 sigma)'
        WHEN a.temp_z_score >= 2.0  THEN 'WARM_ANOMALY (+2 to +3 sigma)'
        WHEN a.temp_z_score <= -3.0 THEN 'EXTREME_COLD_ANOMALY (<= -3 sigma)'
        ELSE                             'COLD_ANOMALY (-3 to -2 sigma)'
    END AS anomaly_category,
    RANK() OVER (
        PARTITION BY a.region
        ORDER BY ABS(a.temp_z_score) DESC
    ) AS regional_severity_rank
FROM iceberg.gold.station_anomalies a
INNER JOIN iceberg.silver.stations s
    ON a.station_id = s.station_id
LEFT JOIN iceberg.gold.station_climatology_baseline b
    ON a.station_id = b.station_id
   AND a.obs_month = b.obs_month
WHERE a.is_anomaly = TRUE
ORDER BY ABS(a.temp_z_score) DESC
LIMIT 200;

-- 4B. Annual Regional Warm vs Cold Anomaly Incidence Rate
SELECT
    obs_year,
    region,
    COUNT(*) AS evaluated_station_months,
    COUNT(*) FILTER (WHERE is_anomaly = TRUE) AS total_anomalies,
    COUNT(*) FILTER (WHERE is_anomaly = TRUE AND temp_z_score >= 2.0) AS warm_anomalies,
    COUNT(*) FILTER (WHERE is_anomaly = TRUE AND temp_z_score <= -2.0) AS cold_anomalies,
    ROUND(
        100.0 * CAST(COUNT(*) FILTER (WHERE is_anomaly = TRUE) AS DOUBLE)
        / NULLIF(COUNT(*), 0),
        2
    ) AS anomaly_rate_pct,
    ROUND(AVG(temp_delta_c), 3) AS mean_temp_delta_c,
    ROUND(AVG(temp_z_score), 3) AS mean_z_score
FROM iceberg.gold.station_anomalies
GROUP BY obs_year, region
ORDER BY obs_year DESC, anomaly_rate_pct DESC;
