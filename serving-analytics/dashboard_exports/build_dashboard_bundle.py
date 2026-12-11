#!/usr/bin/env python3
"""Generate the Apache Superset 4.0.2 V1 dashboard export bundle (YAML + ZIP).

Produces:
  - serving-analytics/dashboard_exports/superset_bundle/... (version-controlled YAMLs)
  - serving-analytics/dashboard_exports/noaa_global_weather_dashboard.zip (importable archive)
"""

from __future__ import annotations

import json
import zipfile
from pathlib import Path
from typing import Any, Dict

import yaml

BUNDLE_ROOT_NAME = "noaa_global_weather_dashboard"

DB_UUID = "11111111-2222-4333-8444-555555555501"
DS_MAP_UUID = "11111111-2222-4333-8444-555555555511"
DS_COVERAGE_UUID = "11111111-2222-4333-8444-555555555512"
DS_SEASONAL_UUID = "11111111-2222-4333-8444-555555555513"
DS_EXTREMES_UUID = "11111111-2222-4333-8444-555555555514"

CHART_MAP_UUID = "11111111-2222-4333-8444-555555555521"
CHART_COVERAGE_UUID = "11111111-2222-4333-8444-555555555522"
CHART_SEASONAL_UUID = "11111111-2222-4333-8444-555555555523"
CHART_EXTREMES_UUID = "11111111-2222-4333-8444-555555555524"
CHART_ANOMALIES_UUID = "11111111-2222-4333-8444-555555555525"

DASHBOARD_UUID = "11111111-2222-4333-8444-555555555599"


def _col(name: str, dtype: str, is_dttm: bool = False) -> Dict[str, Any]:
    return {
        "column_name": name,
        "verbose_name": name,
        "is_dttm": is_dttm,
        "is_active": True,
        "type": dtype,
        "groupby": True,
        "filterable": True,
        "expression": None,
        "description": None,
        "python_date_format": None,
        "extra": None,
    }


def _metric(name: str, verbose: str, expr: str, mtype: str = "custom") -> Dict[str, Any]:
    return {
        "metric_name": name,
        "verbose_name": verbose,
        "metric_type": mtype,
        "expression": expr,
        "description": None,
        "d3format": None,
        "currency": None,
        "extra": None,
        "warning_text": None,
    }


def build_assets() -> Dict[str, Dict[str, Any]]:
    assets: Dict[str, Dict[str, Any]] = {}

    assets["metadata.yaml"] = {
        "version": "1.0.0",
        "type": "Dashboard",
        "timestamp": "2026-12-11T00:00:00+00:00",
    }

    assets["databases/NOAA_Trino_Iceberg.yaml"] = {
        "database_name": "NOAA Trino Iceberg",
        "sqlalchemy_uri": "trino://superset@trino.noaa-platform.svc.cluster.local:8080/iceberg",
        "cache_timeout": None,
        "expose_in_sqllab": True,
        "allow_run_async": False,
        "allow_ctas": False,
        "allow_cvas": False,
        "allow_dml": False,
        "allow_file_upload": False,
        "extra": {
            "metadata_params": {},
            "engine_params": {},
            "metadata_cache_timeout": {},
            "schemas_allowed_for_file_upload": [],
        },
        "uuid": DB_UUID,
        "version": "1.0.0",
    }

    # Dataset 1: Spatio-Temporal Map & Station Anomalies (Virtual SQL on Gold + Silver Stations)
    spatio_temporal_sql = """SELECT
    m.station_id,
    COALESCE(s.station_name, m.station_id) AS station_name,
    m.country_code,
    m.region,
    m.geohash_4,
    m.latitude,
    m.longitude,
    m.obs_year,
    m.obs_month,
    m.obs_season,
    CAST(date_parse(format('%04d-%02d-01', m.obs_year, m.obs_month), '%Y-%m-%d') AS TIMESTAMP) AS period_ts,
    m.obs_count,
    m.avg_temp_c,
    m.max_wind_ms,
    m.total_precip_mm,
    a.baseline_mean_temp_c,
    a.temp_delta_c,
    a.temp_z_score,
    ABS(COALESCE(a.temp_z_score, 0.0)) AS abs_z_score,
    COALESCE(a.is_anomaly, FALSE) AS is_anomaly,
    CASE
        WHEN COALESCE(a.is_anomaly, FALSE) = TRUE AND a.temp_z_score >= 2.0 THEN 'WARM_ANOMALY'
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
WHERE m.latitude IS NOT NULL AND m.longitude IS NOT NULL"""

    assets["datasets/NOAA_Trino_Iceberg/spatio_temporal_station_map.yaml"] = {
        "table_name": "spatio_temporal_station_map",
        "main_dttm_col": "period_ts",
        "description": "Joint spatio-temporal station monthly metrics and Z-score anomalies for Deck.gl map and leaderboard.",
        "default_endpoint": None,
        "offset": 0,
        "cache_timeout": None,
        "catalog": "iceberg",
        "schema": "gold",
        "sql": spatio_temporal_sql,
        "params": None,
        "template_params": None,
        "filter_select_enabled": True,
        "fetch_values_predicate": None,
        "extra": None,
        "normalize_columns": False,
        "always_filter_main_dttm": False,
        "uuid": DS_MAP_UUID,
        "metrics": [
            _metric("count", "COUNT(*)", "COUNT(*)", "count"),
            _metric("max_abs_z", "Max |Z-Score|", "MAX(abs_z_score)"),
            _metric("avg_temp_delta", "Mean Temp Delta (C)", "AVG(temp_delta_c)"),
            _metric("avg_temp", "Mean Temp (C)", "AVG(avg_temp_c)"),
        ],
        "columns": [
            _col("period_ts", "TIMESTAMP", is_dttm=True),
            _col("station_id", "VARCHAR"),
            _col("station_name", "VARCHAR"),
            _col("country_code", "VARCHAR"),
            _col("region", "VARCHAR"),
            _col("geohash_4", "VARCHAR"),
            _col("latitude", "DOUBLE"),
            _col("longitude", "DOUBLE"),
            _col("obs_year", "INTEGER"),
            _col("obs_month", "INTEGER"),
            _col("obs_season", "VARCHAR"),
            _col("obs_count", "BIGINT"),
            _col("avg_temp_c", "DOUBLE"),
            _col("max_wind_ms", "DOUBLE"),
            _col("total_precip_mm", "DOUBLE"),
            _col("baseline_mean_temp_c", "DOUBLE"),
            _col("temp_delta_c", "DOUBLE"),
            _col("temp_z_score", "DOUBLE"),
            _col("abs_z_score", "DOUBLE"),
            _col("is_anomaly", "BOOLEAN"),
            _col("anomaly_status", "VARCHAR"),
        ],
        "version": "1.0.0",
        "database_uuid": DB_UUID,
    }

    # Dataset 2: Annual Regional Station Coverage (Virtual SQL scanning Silver)
    coverage_sql = """SELECT
    CAST(date_parse(format('%04d-01-01', obs_year), '%Y-%m-%d') AS TIMESTAMP) AS year_ts,
    obs_year,
    region,
    COUNT(DISTINCT station_id) AS active_stations,
    COUNT(*) AS total_observations,
    AVG(temperature_c) AS avg_temp_c,
    AVG(precip_rate_mm_hr) AS avg_precip_rate_mm_hr
FROM iceberg.silver.weather_observations
GROUP BY obs_year, region"""

    assets["datasets/NOAA_Trino_Iceberg/annual_station_coverage.yaml"] = {
        "table_name": "annual_station_coverage",
        "main_dttm_col": "year_ts",
        "description": "Annual active station coverage and observation volume scanned directly from iceberg.silver.weather_observations.",
        "default_endpoint": None,
        "offset": 0,
        "cache_timeout": None,
        "catalog": "iceberg",
        "schema": "silver",
        "sql": coverage_sql,
        "params": None,
        "template_params": None,
        "filter_select_enabled": True,
        "fetch_values_predicate": None,
        "extra": None,
        "normalize_columns": False,
        "always_filter_main_dttm": False,
        "uuid": DS_COVERAGE_UUID,
        "metrics": [
            _metric("sum_active_stations", "Active Stations", "SUM(active_stations)"),
            _metric("sum_observations", "Total Observations", "SUM(total_observations)"),
        ],
        "columns": [
            _col("year_ts", "TIMESTAMP", is_dttm=True),
            _col("obs_year", "INTEGER"),
            _col("region", "VARCHAR"),
            _col("active_stations", "BIGINT"),
            _col("total_observations", "BIGINT"),
            _col("avg_temp_c", "DOUBLE"),
            _col("avg_precip_rate_mm_hr", "DOUBLE"),
        ],
        "version": "1.0.0",
        "database_uuid": DB_UUID,
    }

    # Dataset 3: Physical Gold Table seasonal_regional_stats
    assets["datasets/NOAA_Trino_Iceberg/seasonal_regional_stats.yaml"] = {
        "table_name": "seasonal_regional_stats",
        "main_dttm_col": None,
        "description": "Seasonal (DJF/MAM/JJA/SON) and macro-regional climate statistics in iceberg.gold.",
        "default_endpoint": None,
        "offset": 0,
        "cache_timeout": None,
        "catalog": "iceberg",
        "schema": "gold",
        "sql": None,
        "params": None,
        "template_params": None,
        "filter_select_enabled": True,
        "fetch_values_predicate": None,
        "extra": None,
        "normalize_columns": False,
        "always_filter_main_dttm": False,
        "uuid": DS_SEASONAL_UUID,
        "metrics": [
            _metric("mean_seasonal_temp", "Mean Temperature (C)", "AVG(avg_temp_c)"),
            _metric("mean_precip_rate", "Mean Precip Rate (mm/hr)", "AVG(avg_precip_rate_mm_hr)"),
            _metric("mean_wind_speed", "Mean Wind Speed (m/s)", "AVG(avg_wind_ms)"),
        ],
        "columns": [
            _col("obs_year", "INTEGER"),
            _col("obs_season", "VARCHAR"),
            _col("region", "VARCHAR"),
            _col("active_stations", "BIGINT"),
            _col("obs_count", "BIGINT"),
            _col("avg_temp_c", "DOUBLE"),
            _col("p05_temp_c", "DOUBLE"),
            _col("p95_temp_c", "DOUBLE"),
            _col("avg_precip_rate_mm_hr", "DOUBLE"),
            _col("avg_wind_ms", "DOUBLE"),
        ],
        "version": "1.0.0",
        "database_uuid": DB_UUID,
    }

    # Dataset 4: Physical Gold Table extreme_events_summary
    assets["datasets/NOAA_Trino_Iceberg/extreme_events_summary.yaml"] = {
        "table_name": "extreme_events_summary",
        "main_dttm_col": None,
        "description": "Multi-hazard extreme event counts (heat, cold, gale wind, heavy rainfall) by year, month, season, region, and geohash_4.",
        "default_endpoint": None,
        "offset": 0,
        "cache_timeout": None,
        "catalog": "iceberg",
        "schema": "gold",
        "sql": None,
        "params": None,
        "template_params": None,
        "filter_select_enabled": True,
        "fetch_values_predicate": None,
        "extra": None,
        "normalize_columns": False,
        "always_filter_main_dttm": False,
        "uuid": DS_EXTREMES_UUID,
        "metrics": [
            _metric("heat_extremes", "Heat Extremes", "SUM(heat_extreme_count)"),
            _metric("cold_extremes", "Cold Extremes", "SUM(cold_extreme_count)"),
            _metric("high_winds", "High Wind (Gale >= 17.2 m/s)", "SUM(high_wind_count)"),
            _metric("heavy_precips", "Heavy Precipitation", "SUM(heavy_precip_count)"),
        ],
        "columns": [
            _col("obs_year", "INTEGER"),
            _col("obs_month", "INTEGER"),
            _col("obs_season", "VARCHAR"),
            _col("region", "VARCHAR"),
            _col("geohash_4", "VARCHAR"),
            _col("heat_extreme_count", "BIGINT"),
            _col("cold_extreme_count", "BIGINT"),
            _col("high_wind_count", "BIGINT"),
            _col("heavy_precip_count", "BIGINT"),
        ],
        "version": "1.0.0",
        "database_uuid": DB_UUID,
    }

    # Chart 1: Deck.gl Spatio-Temporal Scatterplot Map (Mandatory Analytics #5)
    assets["charts/01_Global_Spatio_Temporal_Anomaly_Map.yaml"] = {
        "slice_name": "Global Spatio-Temporal Station & Anomaly Map (Deck.gl)",
        "description": "Interactive geospatial map of global NOAA stations colored by temperature anomaly status (WARM_ANOMALY, COLD_ANOMALY, NORMAL) and sized by |Z-score|.",
        "certified_by": "Vu Hoang Tuan",
        "certification_details": "Mandatory Analytics #5 - Spatio-Temporal Deck.gl Map",
        "viz_type": "deck_scatter",
        "params": {
            "viz_type": "deck_scatter",
            "spatial": {
                "type": "latlong",
                "latCol": "latitude",
                "lonCol": "longitude",
            },
            "granularity_sqla": "period_ts",
            "time_range": "No filter",
            "point_radius_fixed": {
                "type": "metric",
                "value": "max_abs_z",
            },
            "point_unit": "radius_m",
            "min_radius": 4000,
            "max_radius": 65000,
            "multiplier": 10000,
            "dimension": "anomaly_status",
            "color_scheme": "supersetColors",
            "mapbox_style": "mapbox://styles/mapbox/dark-v9",
            "viewport": {
                "longitude": 15.0,
                "latitude": 20.0,
                "zoom": 1.6,
                "bearing": 0,
                "pitch": 0,
            },
            "autozoom": True,
            "js_columns": [
                "station_name",
                "region",
                "obs_year",
                "obs_month",
                "avg_temp_c",
                "temp_delta_c",
                "temp_z_score",
            ],
            "adhoc_filters": [],
            "row_limit": 25000,
        },
        "query_context": None,
        "cache_timeout": None,
        "uuid": CHART_MAP_UUID,
        "version": "1.0.0",
        "dataset_uuid": DS_MAP_UUID,
    }

    # Chart 2: Annual Station Coverage & Observation Volume (Mandatory Analytics #1)
    assets["charts/02_Station_Coverage_By_Region.yaml"] = {
        "slice_name": "Active Station Coverage Over Time by Macro-Region",
        "description": "Active NOAA ISD reporting stations per year across macro-regions (NA, EU, AS, SA, AF, OC, AN).",
        "certified_by": "Vu Hoang Tuan",
        "certification_details": "Mandatory Analytics #1 - Station Coverage Over Time",
        "viz_type": "echarts_timeseries_bar",
        "params": {
            "viz_type": "echarts_timeseries_bar",
            "x_axis": "year_ts",
            "time_grain_sqla": "P1Y",
            "time_range": "No filter",
            "metrics": ["sum_active_stations"],
            "groupby": ["region"],
            "stack": "Stack",
            "show_legend": True,
            "rich_tooltip": True,
            "y_axis_format": ",d",
            "adhoc_filters": [],
            "row_limit": 10000,
        },
        "query_context": None,
        "cache_timeout": None,
        "uuid": CHART_COVERAGE_UUID,
        "version": "1.0.0",
        "dataset_uuid": DS_COVERAGE_UUID,
    }

    # Chart 3: Seasonal & Regional Temperature Comparison (Mandatory Analytics #2)
    assets["charts/03_Seasonal_Regional_Temperature.yaml"] = {
        "slice_name": "Seasonal Temperature Comparison Across Macro-Regions (DJF/MAM/JJA/SON)",
        "description": "Mean seasonal temperature across macro-regions comparing Boreal/Austral winter and summer regimes.",
        "certified_by": "Vu Hoang Tuan",
        "certification_details": "Mandatory Analytics #2 - Seasonal & Regional Comparison",
        "viz_type": "dist_bar",
        "params": {
            "viz_type": "dist_bar",
            "metrics": ["mean_seasonal_temp"],
            "groupby": ["region"],
            "columns": ["obs_season"],
            "show_legend": True,
            "show_bar_value": False,
            "y_axis_format": ".1f",
            "adhoc_filters": [],
            "row_limit": 5000,
        },
        "query_context": None,
        "cache_timeout": None,
        "uuid": CHART_SEASONAL_UUID,
        "version": "1.0.0",
        "dataset_uuid": DS_SEASONAL_UUID,
    }

    # Chart 4: Extreme Weather Event Frequency Breakdown (Mandatory Analytics #3)
    assets["charts/04_Extreme_Weather_Events_Frequency.yaml"] = {
        "slice_name": "Extreme Weather Event Frequency by Region (Heat, Cold, Gale, Heavy Rain)",
        "description": "Counts of QC-validated extreme weather observations exceeding physical and station p05/p95 thresholds.",
        "certified_by": "Vu Hoang Tuan",
        "certification_details": "Mandatory Analytics #3 - Extreme Event Frequency",
        "viz_type": "dist_bar",
        "params": {
            "viz_type": "dist_bar",
            "metrics": [
                "heat_extremes",
                "cold_extremes",
                "high_winds",
                "heavy_precips",
            ],
            "groupby": ["region"],
            "columns": [],
            "show_legend": True,
            "y_axis_format": ",d",
            "adhoc_filters": [],
            "row_limit": 5000,
        },
        "query_context": None,
        "cache_timeout": None,
        "uuid": CHART_EXTREMES_UUID,
        "version": "1.0.0",
        "dataset_uuid": DS_EXTREMES_UUID,
    }

    # Chart 5: Station-Level Temperature Anomalies Leaderboard Table (Mandatory Analytics #4)
    assets["charts/05_Top_Station_ZScore_Anomalies.yaml"] = {
        "slice_name": "Top Station-Level Temperature Anomalies (|Z-Score| >= 2.0)",
        "description": "Ranked station-month climatological anomalies filtered by baseline_years_count >= 5 and stddev > 0.1 C.",
        "certified_by": "Vu Hoang Tuan",
        "certification_details": "Mandatory Analytics #4 - Station Z-Score Anomalies",
        "viz_type": "table",
        "params": {
            "viz_type": "table",
            "query_mode": "raw",
            "all_columns": [
                "station_id",
                "station_name",
                "country_code",
                "region",
                "geohash_4",
                "obs_year",
                "obs_month",
                "avg_temp_c",
                "baseline_mean_temp_c",
                "temp_delta_c",
                "temp_z_score",
                "anomaly_status",
            ],
            "order_by_cols": [json.dumps(["abs_z_score", False])],
            "adhoc_filters": [
                {
                    "clause": "WHERE",
                    "comparator": True,
                    "expressionType": "SIMPLE",
                    "operator": "==",
                    "subject": "is_anomaly",
                }
            ],
            "row_limit": 200,
            "page_length": 20,
            "include_search": True,
        },
        "query_context": None,
        "cache_timeout": None,
        "uuid": CHART_ANOMALIES_UUID,
        "version": "1.0.0",
        "dataset_uuid": DS_MAP_UUID,
    }

    # Dashboard Layout & Native Spatio-Temporal Filters
    assets["dashboards/NOAA_Global_Weather_Platform.yaml"] = {
        "dashboard_title": "NOAA Global Weather & Extreme-Event Analytics Platform",
        "description": "Distributed Spatio-Temporal Weather Analytics served via Trino 464 on Apache Iceberg (Silver & Gold layers).",
        "css": "",
        "slug": "noaa-global-weather-platform",
        "certified_by": "Vu Hoang Tuan",
        "certification_details": "SoICT HUST Big Data Project 6 - Interactive Spatio-Temporal BI Dashboard",
        "published": True,
        "uuid": DASHBOARD_UUID,
        "position": {
            "DASHBOARD_VERSION_KEY": "v2",
            "ROOT_ID": {
                "type": "ROOT",
                "id": "ROOT_ID",
                "children": ["GRID_ID"],
            },
            "HEADER_ID": {
                "id": "HEADER_ID",
                "type": "HEADER",
                "meta": {
                    "text": "NOAA Global Weather & Extreme-Event Analytics Platform",
                },
            },
            "GRID_ID": {
                "type": "GRID",
                "id": "GRID_ID",
                "children": [
                    "ROW-MAP",
                    "ROW-COVERAGE-SEASONAL",
                    "ROW-EXTREMES-ANOMALIES",
                ],
                "parents": ["ROOT_ID"],
            },
            "ROW-MAP": {
                "type": "ROW",
                "id": "ROW-MAP",
                "children": ["CHART-MAP"],
                "parents": ["ROOT_ID", "GRID_ID"],
                "meta": {"background": "BACKGROUND_TRANSPARENT"},
            },
            "CHART-MAP": {
                "type": "CHART",
                "id": "CHART-MAP",
                "children": [],
                "parents": ["ROOT_ID", "GRID_ID", "ROW-MAP"],
                "meta": {
                    "width": 12,
                    "height": 62,
                    "chartId": 1,
                    "sliceName": "Global Spatio-Temporal Station & Anomaly Map (Deck.gl)",
                    "uuid": CHART_MAP_UUID,
                },
            },
            "ROW-COVERAGE-SEASONAL": {
                "type": "ROW",
                "id": "ROW-COVERAGE-SEASONAL",
                "children": ["CHART-COVERAGE", "CHART-SEASONAL"],
                "parents": ["ROOT_ID", "GRID_ID"],
                "meta": {"background": "BACKGROUND_TRANSPARENT"},
            },
            "CHART-COVERAGE": {
                "type": "CHART",
                "id": "CHART-COVERAGE",
                "children": [],
                "parents": ["ROOT_ID", "GRID_ID", "ROW-COVERAGE-SEASONAL"],
                "meta": {
                    "width": 6,
                    "height": 50,
                    "chartId": 2,
                    "sliceName": "Active Station Coverage Over Time by Macro-Region",
                    "uuid": CHART_COVERAGE_UUID,
                },
            },
            "CHART-SEASONAL": {
                "type": "CHART",
                "id": "CHART-SEASONAL",
                "children": [],
                "parents": ["ROOT_ID", "GRID_ID", "ROW-COVERAGE-SEASONAL"],
                "meta": {
                    "width": 6,
                    "height": 50,
                    "chartId": 3,
                    "sliceName": "Seasonal Temperature Comparison Across Macro-Regions (DJF/MAM/JJA/SON)",
                    "uuid": CHART_SEASONAL_UUID,
                },
            },
            "ROW-EXTREMES-ANOMALIES": {
                "type": "ROW",
                "id": "ROW-EXTREMES-ANOMALIES",
                "children": ["CHART-EXTREMES", "CHART-ANOMALIES"],
                "parents": ["ROOT_ID", "GRID_ID"],
                "meta": {"background": "BACKGROUND_TRANSPARENT"},
            },
            "CHART-EXTREMES": {
                "type": "CHART",
                "id": "CHART-EXTREMES",
                "children": [],
                "parents": ["ROOT_ID", "GRID_ID", "ROW-EXTREMES-ANOMALIES"],
                "meta": {
                    "width": 5,
                    "height": 55,
                    "chartId": 4,
                    "sliceName": "Extreme Weather Event Frequency by Region (Heat, Cold, Gale, Heavy Rain)",
                    "uuid": CHART_EXTREMES_UUID,
                },
            },
            "CHART-ANOMALIES": {
                "type": "CHART",
                "id": "CHART-ANOMALIES",
                "children": [],
                "parents": ["ROOT_ID", "GRID_ID", "ROW-EXTREMES-ANOMALIES"],
                "meta": {
                    "width": 7,
                    "height": 55,
                    "chartId": 5,
                    "sliceName": "Top Station-Level Temperature Anomalies (|Z-Score| >= 2.0)",
                    "uuid": CHART_ANOMALIES_UUID,
                },
            },
        },
        "metadata": {
            "color_scheme": "supersetColors",
            "refresh_frequency": 0,
            "expanded_slices": {},
            "label_colors": {
                "WARM_ANOMALY": "#D32F2F",
                "COLD_ANOMALY": "#1976D2",
                "NORMAL": "#66BB6A",
            },
            "timed_refresh_immune_slices": [],
            "cross_filters_enabled": True,
            "default_filters": "{}",
            "native_filter_configuration": [
                {
                    "id": "NATIVE_FILTER-YEAR",
                    "name": "Observation Year",
                    "filterType": "filter_select",
                    "targets": [
                        {"datasetUuid": DS_MAP_UUID, "column": {"name": "obs_year"}},
                        {"datasetUuid": DS_COVERAGE_UUID, "column": {"name": "obs_year"}},
                        {"datasetUuid": DS_SEASONAL_UUID, "column": {"name": "obs_year"}},
                        {"datasetUuid": DS_EXTREMES_UUID, "column": {"name": "obs_year"}},
                    ],
                    "controlValues": {
                        "enableEmptyFilter": False,
                        "multiSelect": True,
                        "searchAllOptions": True,
                    },
                    "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
                    "type": "NATIVE_FILTER",
                },
                {
                    "id": "NATIVE_FILTER-REGION",
                    "name": "Macro-Region",
                    "filterType": "filter_select",
                    "targets": [
                        {"datasetUuid": DS_MAP_UUID, "column": {"name": "region"}},
                        {"datasetUuid": DS_COVERAGE_UUID, "column": {"name": "region"}},
                        {"datasetUuid": DS_SEASONAL_UUID, "column": {"name": "region"}},
                        {"datasetUuid": DS_EXTREMES_UUID, "column": {"name": "region"}},
                    ],
                    "controlValues": {
                        "enableEmptyFilter": False,
                        "multiSelect": True,
                        "searchAllOptions": True,
                    },
                    "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
                    "type": "NATIVE_FILTER",
                },
                {
                    "id": "NATIVE_FILTER-SEASON",
                    "name": "Meteorological Season",
                    "filterType": "filter_select",
                    "targets": [
                        {"datasetUuid": DS_MAP_UUID, "column": {"name": "obs_season"}},
                        {"datasetUuid": DS_SEASONAL_UUID, "column": {"name": "obs_season"}},
                        {"datasetUuid": DS_EXTREMES_UUID, "column": {"name": "obs_season"}},
                    ],
                    "controlValues": {
                        "enableEmptyFilter": False,
                        "multiSelect": True,
                        "searchAllOptions": True,
                    },
                    "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
                    "type": "NATIVE_FILTER",
                },
            ],
        },
        "version": "1.0.0",
    }

    return assets


def main() -> None:
    export_dir = Path(__file__).resolve().parent
    bundle_dir = export_dir / "superset_bundle"
    zip_path = export_dir / f"{BUNDLE_ROOT_NAME}.zip"

    assets = build_assets()

    for rel_path, content in assets.items():
        target = bundle_dir / rel_path
        target.parent.mkdir(parents=True, exist_ok=True)
        yaml_text = yaml.safe_dump(
            content,
            sort_keys=False,
            allow_unicode=True,
            default_flow_style=False,
        )
        target.write_text(yaml_text, encoding="utf-8")

    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for rel_path in sorted(assets.keys()):
            src = bundle_dir / rel_path
            arcname = f"{BUNDLE_ROOT_NAME}/{rel_path}"
            zf.write(src, arcname=arcname)

    print(f"Generated {len(assets)} YAML files in: {bundle_dir}")
    print(f"Packaged Superset 4.0.2 dashboard archive: {zip_path}")


if __name__ == "__main__":
    main()
