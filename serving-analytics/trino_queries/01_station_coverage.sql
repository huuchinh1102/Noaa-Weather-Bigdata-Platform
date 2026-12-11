-- =============================================================================
-- Mandatory Analytics Query 01: Station Coverage & Temperature/Precip Distribution
-- Engine : Trino 464 (Catalog: iceberg)
-- Sources: iceberg.silver.weather_observations + iceberg.silver.stations
-- Contract: docs/INTERFACE_CONTRACT.md (Section 4.1 & Section 5)
-- =============================================================================

-- 1A. Annual & Regional Station Coverage + Temperature/Precipitation Quantiles
WITH catalog_capacity AS (
    SELECT
        region,
        COUNT(DISTINCT station_id) AS total_registered_stations
    FROM iceberg.silver.stations
    GROUP BY region
),
yearly_regional_obs AS (
    SELECT
        w.obs_year,
        w.region,
        COUNT(DISTINCT w.station_id) AS active_stations,
        COUNT(*) AS total_observations,
        ROUND(CAST(COUNT(*) AS DOUBLE) / NULLIF(COUNT(DISTINCT w.station_id), 0), 1) AS avg_obs_per_station,
        -- Temperature distribution (°C)
        ROUND(MIN(w.temperature_c), 2) AS min_temp_c,
        ROUND(approx_percentile(w.temperature_c, 0.05), 2) AS p05_temp_c,
        ROUND(approx_percentile(w.temperature_c, 0.50), 2) AS median_temp_c,
        ROUND(AVG(w.temperature_c), 2) AS avg_temp_c,
        ROUND(approx_percentile(w.temperature_c, 0.95), 2) AS p95_temp_c,
        ROUND(MAX(w.temperature_c), 2) AS max_temp_c,
        -- Precipitation rate distribution (normalized mm/hr across AA1 periods)
        COUNT(*) FILTER (WHERE w.precip_rate_mm_hr IS NOT NULL) AS valid_precip_obs,
        COUNT(*) FILTER (WHERE w.precip_rate_mm_hr > 0.0) AS wet_obs_count,
        ROUND(
            100.0 * CAST(COUNT(*) FILTER (WHERE w.precip_rate_mm_hr > 0.0) AS DOUBLE)
            / NULLIF(COUNT(*) FILTER (WHERE w.precip_rate_mm_hr IS NOT NULL), 0),
            2
        ) AS wet_hours_pct,
        ROUND(AVG(w.precip_rate_mm_hr), 4) AS avg_precip_rate_mm_hr,
        ROUND(approx_percentile(w.precip_rate_mm_hr, 0.95), 3) AS p95_precip_rate_mm_hr,
        ROUND(MAX(w.precip_rate_mm_hr), 2) AS max_precip_rate_mm_hr
    FROM iceberg.silver.weather_observations w
    INNER JOIN iceberg.silver.stations s
        ON w.station_id = s.station_id
    GROUP BY w.obs_year, w.region
)
SELECT
    y.obs_year,
    y.region,
    y.active_stations,
    c.total_registered_stations,
    ROUND(
        100.0 * CAST(y.active_stations AS DOUBLE) / NULLIF(c.total_registered_stations, 0),
        2
    ) AS station_coverage_pct,
    y.total_observations,
    y.avg_obs_per_station,
    y.min_temp_c,
    y.p05_temp_c,
    y.median_temp_c,
    y.avg_temp_c,
    y.p95_temp_c,
    y.max_temp_c,
    y.valid_precip_obs,
    y.wet_obs_count,
    y.wet_hours_pct,
    y.avg_precip_rate_mm_hr,
    y.p95_precip_rate_mm_hr,
    y.max_precip_rate_mm_hr
FROM yearly_regional_obs y
LEFT JOIN catalog_capacity c
    ON y.region = c.region
ORDER BY y.obs_year DESC, y.total_observations DESC;

-- 1B. Global Temperature & Rainfall Intensity Histogram (Full Silver Scan)
SELECT
    region,
    CASE
        WHEN temperature_c < -20.0 THEN '1_Extreme_Cold (< -20C)'
        WHEN temperature_c < 0.0   THEN '2_Freezing (-20C to 0C)'
        WHEN temperature_c < 10.0  THEN '3_Cool (0C to 10C)'
        WHEN temperature_c < 20.0  THEN '4_Mild (10C to 20C)'
        WHEN temperature_c < 30.0  THEN '5_Warm (20C to 30C)'
        WHEN temperature_c < 35.0  THEN '6_Hot (30C to 35C)'
        ELSE                            '7_Extreme_Heat (>= 35C)'
    END AS temp_band,
    CASE
        WHEN precip_rate_mm_hr IS NULL      THEN '0_Unreported'
        WHEN precip_rate_mm_hr = 0.0        THEN '1_Dry (0 mm/hr)'
        WHEN precip_rate_mm_hr < 2.5        THEN '2_Light (< 2.5 mm/hr)'
        WHEN precip_rate_mm_hr < 10.0       THEN '3_Moderate (2.5-10 mm/hr)'
        WHEN precip_rate_mm_hr < 50.0       THEN '4_Heavy (10-50 mm/hr)'
        ELSE                                     '5_Violent (>= 50 mm/hr)'
    END AS precip_intensity_class,
    COUNT(*) AS observation_count
FROM iceberg.silver.weather_observations
WHERE temperature_c IS NOT NULL
GROUP BY 1, 2, 3
ORDER BY region, temp_band, precip_intensity_class;
