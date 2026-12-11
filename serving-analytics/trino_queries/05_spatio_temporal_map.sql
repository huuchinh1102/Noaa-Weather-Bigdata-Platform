-- =============================================================================
-- Mandatory Analytics Query 05: Joint Spatio-Temporal Map & Drill-Down Queries
-- Engine : Trino 464 (Catalog: iceberg)
-- Sources: iceberg.gold.station_anomalies + iceberg.gold.station_monthly_stats
--          + iceberg.silver.stations & iceberg.silver.weather_observations
-- Contract: docs/INTERFACE_CONTRACT.md (Section 4.1, 4.2 & Section 5)
-- =============================================================================

-- 5A. Superset Deck.gl Spatio-Temporal Map Dataset (Station Coordinates + Monthly Time Axis)
SELECT
    m.station_id,
    COALESCE(s.station_name, m.station_id) AS station_name,
    m.country_code,
    m.region,
    m.geohash_4,
    SUBSTR(m.geohash_4, 1, 2) AS geohash_2,
    m.latitude,
    m.longitude,
    s.elevation_m,
    m.obs_year,
    m.obs_month,
    m.obs_season,
    CAST(
        date_parse(
            format('%04d-%02d-01', m.obs_year, m.obs_month),
            '%Y-%m-%d'
        ) AS TIMESTAMP
    ) AS period_ts,
    m.obs_count,
    ROUND(m.avg_temp_c, 2) AS avg_temp_c,
    ROUND(m.min_temp_c, 2) AS min_temp_c,
    ROUND(m.max_temp_c, 2) AS max_temp_c,
    ROUND(m.avg_wind_ms, 2) AS avg_wind_ms,
    ROUND(m.max_wind_ms, 2) AS max_wind_ms,
    ROUND(m.total_precip_mm, 2) AS total_precip_mm,
    ROUND(m.avg_slp_hpa, 2) AS avg_slp_hpa,
    ROUND(a.baseline_mean_temp_c, 2) AS baseline_mean_temp_c,
    ROUND(a.temp_delta_c, 2) AS temp_delta_c,
    ROUND(a.temp_z_score, 3) AS temp_z_score,
    COALESCE(a.is_anomaly, FALSE) AS is_anomaly,
    CASE
        WHEN COALESCE(a.is_anomaly, FALSE) = TRUE AND a.temp_z_score >= 2.0  THEN 'WARM_ANOMALY'
        WHEN COALESCE(a.is_anomaly, FALSE) = TRUE AND a.temp_z_score <= -2.0 THEN 'COLD_ANOMALY'
        ELSE 'NORMAL'
    END AS anomaly_status
FROM iceberg.gold.station_monthly_stats m
LEFT JOIN iceberg.gold.station_anomalies a
    ON m.station_id = a.station_id
   AND m.obs_year = a.obs_year
   AND m.obs_month = a.obs_month
LEFT JOIN iceberg.silver.stations s
    ON m.station_id = s.station_id
WHERE m.latitude IS NOT NULL
  AND m.longitude IS NOT NULL;

-- 5B. Spatio-Temporal Silver Drill-Down (Partition Pruning on Year/Month + Spatial Bounding Box / Geohash)
-- Example focus window: East & Southeast Asia (latitude 5..45N, longitude 95..145E) during Boreal Summer (JJA)
SELECT
    w.obs_date,
    w.region,
    SUBSTR(w.geohash_4, 1, 3) AS geohash_3,
    ROUND(AVG(w.latitude), 3) AS centroid_lat,
    ROUND(AVG(w.longitude), 3) AS centroid_lon,
    COUNT(DISTINCT w.station_id) AS station_count,
    COUNT(*) AS hourly_obs_count,
    ROUND(AVG(w.temperature_c), 2) AS mean_temp_c,
    ROUND(MAX(w.temperature_c), 2) AS peak_temp_c,
    ROUND(MAX(w.wind_speed_ms), 2) AS max_gust_wind_ms,
    ROUND(AVG(w.precip_rate_mm_hr), 3) AS mean_precip_rate_mm_hr
FROM iceberg.silver.weather_observations w
WHERE w.obs_season = 'JJA'
  AND w.latitude BETWEEN 5.0 AND 45.0
  AND w.longitude BETWEEN 95.0 AND 145.0
GROUP BY w.obs_date, w.region, SUBSTR(w.geohash_4, 1, 3)
ORDER BY w.obs_date DESC, hourly_obs_count DESC
LIMIT 500;
