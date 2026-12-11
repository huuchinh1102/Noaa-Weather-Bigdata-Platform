#!/usr/bin/env python3
"""Compute and materialize all 5 contract-locked Iceberg Gold analytics tables.

Target tables in docs/INTERFACE_CONTRACT.md (Section 4.2):
  1. <ns>.station_monthly_stats        PARTITIONED BY (obs_year)
  2. <ns>.seasonal_regional_stats
  3. <ns>.station_climatology_baseline
  4. <ns>.station_anomalies            PARTITIONED BY (obs_year)
  5. <ns>.extreme_events_summary       PARTITIONED BY (obs_year)
"""

from __future__ import annotations

import argparse
import csv
import os
import sys
import time
from pathlib import Path
from typing import Any, Dict, List

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from common.ddl import (
    GOLD_EXTREME_EVENTS_SUMMARY_SPEC,
    GOLD_SEASONAL_REGIONAL_STATS_SPEC,
    GOLD_STATION_ANOMALIES_SPEC,
    GOLD_STATION_CLIMATOLOGY_BASELINE_SPEC,
    GOLD_STATION_MONTHLY_STATS_SPEC,
    GOLD_TABLE_SPECS,
    IcebergTableSpec,
    ensure_namespace,
)
from common.spark_session import build_spark

DEFAULT_MIN_BASELINE_YEARS = 5
MIN_BASELINE_STDDEV_C = 0.1
ANOMALY_Z_THRESHOLD = 2.0

HEAT_EXTREME_FIXED_C = 35.0
COLD_EXTREME_FIXED_C = -20.0
HIGH_WIND_GALE_MS = 17.2
HEAVY_PRECIP_RATE_MM_HR = 10.0
HEAVY_PRECIP_24H_DEPTH_MM = 50.0


def season_for_month(month_col: Column) -> Column:
    """Map calendar month (1..12) to meteorological season (DJF, MAM, JJA, SON)."""
    return (
        F.when(month_col.isin(12, 1, 2), F.lit("DJF"))
        .when(month_col.isin(3, 4, 5), F.lit("MAM"))
        .when(month_col.isin(6, 7, 8), F.lit("JJA"))
        .otherwise(F.lit("SON"))
    )


def compute_station_monthly_stats(silver_df: DataFrame) -> DataFrame:
    """Build Table 1: station_monthly_stats.

    Controlled monthly precipitation policy (INTERFACE_CONTRACT.md Section 4.2.1 &
    data_cleaning_policy.md Section 1):
      - NOAA AA1 mixes accumulation windows (1h, 3h, 6h, 12h, 24h), so raw
        `precip_depth_mm` must NEVER be summed blindly across different periods.
      - When 1-hour reports (`precip_period_hours == 1`) represent at least 50%
        of valid precipitation reports for the station-month, use the exact sum
        of 1-hour depths (`SUM(precip_depth_mm WHERE precip_period_hours = 1)`).
      - Otherwise (e.g. synoptic stations reporting 6h/12h/24h windows), normalize
        using `AVG(precip_rate_mm_hr) * 24.0 * active_days`.
      - If no valid precipitation observations exist in the month, emit NULL.
    """
    valid_hourly_precip = (F.col("precip_period_hours") == 1) & F.col("precip_depth_mm").isNotNull()
    valid_any_precip = F.col("precip_rate_mm_hr").isNotNull()

    agg_df = (
        silver_df.groupBy("station_id", "obs_year", "obs_month")
        .agg(
            F.first("obs_season", ignorenulls=True).alias("_raw_season"),
            F.first("region", ignorenulls=True).alias("region"),
            F.first("country_code", ignorenulls=True).alias("country_code"),
            F.first("latitude", ignorenulls=True).cast("double").alias("latitude"),
            F.first("longitude", ignorenulls=True).cast("double").alias("longitude"),
            F.first("geohash_4", ignorenulls=True).alias("geohash_4"),
            F.count(F.lit(1)).cast("bigint").alias("obs_count"),
            F.countDistinct("obs_date").cast("double").alias("_active_days"),
            F.avg("temperature_c").cast("double").alias("avg_temp_c"),
            F.min("temperature_c").cast("double").alias("min_temp_c"),
            F.max("temperature_c").cast("double").alias("max_temp_c"),
            F.avg("wind_speed_ms").cast("double").alias("avg_wind_ms"),
            F.max("wind_speed_ms").cast("double").alias("max_wind_ms"),
            F.avg("sea_level_pressure_hpa").cast("double").alias("avg_slp_hpa"),
            F.sum(F.when(valid_hourly_precip, F.col("precip_depth_mm")).otherwise(F.lit(0.0)))
            .cast("double")
            .alias("_hourly_precip_sum"),
            F.sum(F.when(valid_hourly_precip, F.lit(1)).otherwise(F.lit(0))).alias("_hourly_precip_cnt"),
            F.sum(F.when(valid_any_precip, F.lit(1)).otherwise(F.lit(0))).alias("_any_precip_cnt"),
            F.avg("precip_rate_mm_hr").cast("double").alias("_avg_precip_rate_mm_hr"),
        )
        .withColumn(
            "obs_season",
            F.coalesce(F.col("_raw_season"), season_for_month(F.col("obs_month"))),
        )
        .withColumn(
            "total_precip_mm",
            F.when(F.col("_any_precip_cnt") == 0, F.lit(None).cast("double"))
            .when(
                (F.col("_hourly_precip_cnt") > 0)
                & (F.col("_hourly_precip_cnt") >= (F.col("_any_precip_cnt") * F.lit(0.5))),
                F.col("_hourly_precip_sum"),
            )
            .otherwise(F.col("_avg_precip_rate_mm_hr") * F.lit(24.0) * F.col("_active_days"))
            .cast("double"),
        )
    )

    return agg_df.select(*GOLD_STATION_MONTHLY_STATS_SPEC.column_names)


def compute_seasonal_regional_stats(silver_df: DataFrame) -> DataFrame:
    """Build Table 2: seasonal_regional_stats."""
    df = (
        silver_df.withColumn(
            "_season",
            F.coalesce(F.col("obs_season"), season_for_month(F.col("obs_month"))),
        )
        .groupBy(
            F.col("obs_year").cast("int").alias("obs_year"),
            F.col("_season").alias("obs_season"),
            F.coalesce(F.col("region"), F.lit("OTHER")).alias("region"),
        )
        .agg(
            F.countDistinct("station_id").cast("bigint").alias("active_stations"),
            F.count(F.lit(1)).cast("bigint").alias("obs_count"),
            F.avg("temperature_c").cast("double").alias("avg_temp_c"),
            F.percentile_approx("temperature_c", 0.05, 10000).cast("double").alias("p05_temp_c"),
            F.percentile_approx("temperature_c", 0.95, 10000).cast("double").alias("p95_temp_c"),
            F.avg("precip_rate_mm_hr").cast("double").alias("avg_precip_rate_mm_hr"),
            F.avg("wind_speed_ms").cast("double").alias("avg_wind_ms"),
        )
    )
    return df.select(*GOLD_SEASONAL_REGIONAL_STATS_SPEC.column_names)


def compute_station_climatology_baseline(
    silver_df: DataFrame,
    monthly_stats_df: DataFrame,
) -> DataFrame:
    """Build Table 3: station_climatology_baseline.

    Combines:
      - Inter-annual monthly statistics (`baseline_years_count`, `mean_temp_c`,
        `stddev_temp_c`, `mean_precip_mm`) from `station_monthly_stats` so monthly
        Z-score anomalies compare monthly averages against inter-annual monthly spread.
      - Observation-level empirical quantiles (`baseline_obs_count`, `p05_temp_c`,
        `p95_temp_c`, `p95_wind_ms`) from `silver_df` so hourly extreme-event detection
        compares individual observations against observation-level 5th/95th percentiles.
    """
    monthly_clim = monthly_stats_df.groupBy("station_id", "obs_month").agg(
        F.countDistinct(
            F.when(F.col("avg_temp_c").isNotNull(), F.col("obs_year"))
        )
        .cast("int")
        .alias("baseline_years_count"),
        F.avg("avg_temp_c").cast("double").alias("mean_temp_c"),
        F.stddev_samp("avg_temp_c").cast("double").alias("stddev_temp_c"),
        F.avg("total_precip_mm").cast("double").alias("mean_precip_mm"),
    )

    obs_quantiles = silver_df.groupBy("station_id", "obs_month").agg(
        F.count(F.lit(1)).cast("bigint").alias("baseline_obs_count"),
        F.percentile_approx("temperature_c", 0.05, 10000).cast("double").alias("p05_temp_c"),
        F.percentile_approx("temperature_c", 0.95, 10000).cast("double").alias("p95_temp_c"),
        F.percentile_approx("wind_speed_ms", 0.95, 10000).cast("double").alias("p95_wind_ms"),
    )

    baseline_df = obs_quantiles.join(monthly_clim, on=["station_id", "obs_month"], how="left").withColumn(
        "baseline_years_count",
        F.coalesce(F.col("baseline_years_count"), F.lit(0)).cast("int"),
    )

    return baseline_df.select(*GOLD_STATION_CLIMATOLOGY_BASELINE_SPEC.column_names)


def compute_station_anomalies(
    monthly_stats_df: DataFrame,
    baseline_df: DataFrame,
    min_baseline_years: int = DEFAULT_MIN_BASELINE_YEARS,
) -> DataFrame:
    """Build Table 4: station_anomalies using contract-locked Z-score rules.

    Formulas (INTERFACE_CONTRACT.md Section 4.2.4):
      - temp_delta_c = avg_temp_c - baseline_mean_temp_c
      - temp_z_score = (avg_temp_c - baseline_mean_temp_c) / stddev_temp_c
      - is_anomaly   = (ABS(temp_z_score) >= 2.0) AND baseline_years_count >= 5 AND stddev_temp_c > 0.1
    """
    b_sel = baseline_df.select(
        F.col("station_id"),
        F.col("obs_month"),
        F.col("baseline_years_count"),
        F.col("mean_temp_c").alias("baseline_mean_temp_c"),
        F.col("stddev_temp_c").alias("_baseline_stddev_temp_c"),
    )

    joined = (
        monthly_stats_df.filter(F.col("avg_temp_c").isNotNull())
        .join(F.broadcast(b_sel), on=["station_id", "obs_month"], how="left")
        .withColumn(
            "temp_delta_c",
            (F.col("avg_temp_c") - F.col("baseline_mean_temp_c")).cast("double"),
        )
        .withColumn(
            "temp_z_score",
            F.when(
                F.col("_baseline_stddev_temp_c").isNotNull()
                & (F.col("_baseline_stddev_temp_c") > F.lit(0.0)),
                (F.col("avg_temp_c") - F.col("baseline_mean_temp_c"))
                / F.col("_baseline_stddev_temp_c"),
            )
            .otherwise(F.lit(None).cast("double"))
            .cast("double"),
        )
        .withColumn(
            "is_anomaly",
            F.coalesce(
                (F.col("baseline_years_count") >= F.lit(min_baseline_years))
                & (F.col("_baseline_stddev_temp_c") > F.lit(MIN_BASELINE_STDDEV_C))
                & (F.abs(F.col("temp_z_score")) >= F.lit(ANOMALY_Z_THRESHOLD)),
                F.lit(False),
            ),
        )
    )

    return joined.select(*GOLD_STATION_ANOMALIES_SPEC.column_names)


def compute_extreme_events_summary(
    silver_df: DataFrame,
    baseline_df: DataFrame,
    min_baseline_years: int = DEFAULT_MIN_BASELINE_YEARS,
) -> DataFrame:
    """Build Table 5: extreme_events_summary using explicit physical & percentile thresholds.

    Thresholds (INTERFACE_CONTRACT.md Section 4.2.5):
      - heat_extreme: temperature_c >= 35.0 OR (has_valid_baseline AND temperature_c >= station_p95_temp_c)
      - cold_extreme: temperature_c <= -20.0 OR (has_valid_baseline AND temperature_c <= station_p05_temp_c)
      - high_wind:    wind_speed_ms >= 17.2
      - heavy_precip: precip_rate_mm_hr >= 10.0 OR (precip_period_hours == 24 AND precip_depth_mm >= 50.0)
    """
    b_quantiles = baseline_df.select(
        F.col("station_id"),
        F.col("obs_month"),
        F.col("baseline_years_count"),
        F.col("p05_temp_c").alias("_station_p05_temp_c"),
        F.col("p95_temp_c").alias("_station_p95_temp_c"),
    )

    has_baseline = F.col("baseline_years_count") >= F.lit(min_baseline_years)

    is_heat = F.col("temperature_c").isNotNull() & (
        (F.col("temperature_c") >= F.lit(HEAT_EXTREME_FIXED_C))
        | (
            has_baseline
            & F.col("_station_p95_temp_c").isNotNull()
            & (F.col("temperature_c") >= F.col("_station_p95_temp_c"))
        )
    )

    is_cold = F.col("temperature_c").isNotNull() & (
        (F.col("temperature_c") <= F.lit(COLD_EXTREME_FIXED_C))
        | (
            has_baseline
            & F.col("_station_p05_temp_c").isNotNull()
            & (F.col("temperature_c") <= F.col("_station_p05_temp_c"))
        )
    )

    is_high_wind = F.col("wind_speed_ms").isNotNull() & (
        F.col("wind_speed_ms") >= F.lit(HIGH_WIND_GALE_MS)
    )

    is_heavy_precip = (
        F.col("precip_rate_mm_hr").isNotNull()
        & (F.col("precip_rate_mm_hr") >= F.lit(HEAVY_PRECIP_RATE_MM_HR))
    ) | (
        (F.col("precip_period_hours") == F.lit(24))
        & F.col("precip_depth_mm").isNotNull()
        & (F.col("precip_depth_mm") >= F.lit(HEAVY_PRECIP_24H_DEPTH_MM))
    )

    enriched = silver_df.join(
        F.broadcast(b_quantiles),
        on=["station_id", "obs_month"],
        how="left",
    ).withColumn(
        "_season",
        F.coalesce(F.col("obs_season"), season_for_month(F.col("obs_month"))),
    )

    summary_df = enriched.groupBy(
        F.col("obs_year").cast("int").alias("obs_year"),
        F.col("obs_month").cast("int").alias("obs_month"),
        F.col("_season").alias("obs_season"),
        F.coalesce(F.col("region"), F.lit("OTHER")).alias("region"),
        F.col("geohash_4"),
    ).agg(
        F.sum(F.when(is_heat, F.lit(1)).otherwise(F.lit(0)))
        .cast("bigint")
        .alias("heat_extreme_count"),
        F.sum(F.when(is_cold, F.lit(1)).otherwise(F.lit(0)))
        .cast("bigint")
        .alias("cold_extreme_count"),
        F.sum(F.when(is_high_wind, F.lit(1)).otherwise(F.lit(0)))
        .cast("bigint")
        .alias("high_wind_count"),
        F.sum(F.when(is_heavy_precip, F.lit(1)).otherwise(F.lit(0)))
        .cast("bigint")
        .alias("heavy_precip_count"),
    )

    return summary_df.select(*GOLD_EXTREME_EVENTS_SUMMARY_SPEC.column_names)


def compute_all_gold_tables(
    silver_df: DataFrame,
    min_baseline_years: int = DEFAULT_MIN_BASELINE_YEARS,
) -> Dict[str, DataFrame]:
    """Compute all 5 Gold DataFrames in dependency order."""
    monthly_stats_df = compute_station_monthly_stats(silver_df).cache()
    seasonal_regional_df = compute_seasonal_regional_stats(silver_df)
    baseline_df = compute_station_climatology_baseline(silver_df, monthly_stats_df).cache()
    anomalies_df = compute_station_anomalies(
        monthly_stats_df,
        baseline_df,
        min_baseline_years=min_baseline_years,
    )
    extremes_df = compute_extreme_events_summary(
        silver_df,
        baseline_df,
        min_baseline_years=min_baseline_years,
    )

    return {
        "station_monthly_stats": monthly_stats_df,
        "seasonal_regional_stats": seasonal_regional_df,
        "station_climatology_baseline": baseline_df,
        "station_anomalies": anomalies_df,
        "extreme_events_summary": extremes_df,
    }


def build_synthetic_silver_df(spark: SparkSession, num_rows: int) -> DataFrame:
    """Generate a multi-year (2015-2024) synthetic Silver DataFrame for smoke testing.

    Uses a bijective mixed-radix layout across 8 stations x 10 years x 12 months (960 cells)
    so `baseline_years_count == 10 >= 5` is guaranteed when num_rows >= 960, and injects
    genuine >2-sigma warm/cold anomalies and extreme heat/cold/gale/precip events.
    """
    regions = F.array(
        F.lit("NA"), F.lit("EU"), F.lit("AS"), F.lit("SA"),
        F.lit("AF"), F.lit("OC"), F.lit("AN"), F.lit("OTHER"),
    )
    countries = F.array(
        F.lit("US"), F.lit("UK"), F.lit("VM"), F.lit("BR"),
        F.lit("SF"), F.lit("AS"), F.lit("AY"), F.lit("JA"),
    )
    geohashes = F.array(
        F.lit("dr5r"), F.lit("gcpv"), F.lit("w7er"), F.lit("6gkz"),
        F.lit("k3vp"), F.lit("r3gx"), F.lit("45x1"), F.lit("xn76"),
    )

    base = (
        spark.range(0, num_rows)
        .withColumn("station_idx", (F.col("id") % F.lit(8)).cast("int"))
        .withColumn("obs_year", (F.lit(2015) + ((F.col("id") / F.lit(8)).cast("int") % F.lit(10))).cast("int"))
        .withColumn("obs_month", (F.lit(1) + ((F.col("id") / F.lit(80)).cast("int") % F.lit(12))).cast("int"))
        .withColumn("obs_day", (F.lit(1) + ((F.col("id") / F.lit(960)).cast("int") % F.lit(28))).cast("int"))
        .withColumn("obs_hour", (F.col("id") % F.lit(24)).cast("int"))
    )

    # Normal seasonal baseline + small year jitter + strong warm/cold anomalies in 2024
    seasonal_base_temp = (
        F.lit(15.0)
        + (F.col("station_idx") - F.lit(4)).cast("double") * F.lit(3.0)
        + (F.col("obs_month") - F.lit(6)).cast("double") * F.lit(1.5)
        + ((F.col("obs_year") - F.lit(2015)) % F.lit(3)).cast("double") * F.lit(0.5)
    )
    anomaly_boost = F.when(
        (F.col("obs_year") == 2024) & (F.col("obs_month") == 7) & (F.col("station_idx") == 2),
        F.lit(12.0),
    ).when(
        (F.col("obs_year") == 2024) & (F.col("obs_month") == 1) & (F.col("station_idx") == 0),
        F.lit(-28.0),
    ).otherwise(F.lit(0.0))

    temp_expr = (seasonal_base_temp + anomaly_boost).cast("double")
    wind_expr = F.when(F.col("id") % F.lit(40) == 0, F.lit(21.5)).otherwise(
        ((F.col("id") % F.lit(120)).cast("double") / F.lit(10.0))
    )
    precip_rate_expr = F.when(F.col("id") % F.lit(50) == 0, F.lit(14.5)).otherwise(
        ((F.col("id") % F.lit(25)).cast("double") / F.lit(10.0))
    )

    return base.select(
        F.format_string("488%03d99999", F.col("station_idx")).alias("station_id"),
        F.to_timestamp(
            F.format_string(
                "%04d-%02d-%02d %02d:00:00",
                F.col("obs_year"),
                F.col("obs_month"),
                F.col("obs_day"),
                F.col("obs_hour"),
            )
        ).alias("observation_ts"),
        F.to_date(
            F.format_string(
                "%04d-%02d-%02d",
                F.col("obs_year"),
                F.col("obs_month"),
                F.col("obs_day"),
            )
        ).alias("obs_date"),
        F.col("obs_year"),
        F.col("obs_month"),
        season_for_month(F.col("obs_month")).alias("obs_season"),
        F.lit("FM-15").alias("report_type"),
        (F.lit(-50.0) + F.col("station_idx").cast("double") * F.lit(7.5)).alias("latitude"),
        (F.lit(-120.0) + F.col("station_idx").cast("double") * F.lit(15.0)).alias("longitude"),
        F.lit(25.0).alias("elevation_m"),
        countries[(F.col("station_idx") % F.size(countries)).cast("int")].alias("country_code"),
        regions[(F.col("station_idx") % F.size(regions)).cast("int")].alias("region"),
        geohashes[(F.col("station_idx") % F.size(geohashes)).cast("int")].alias("geohash_4"),
        temp_expr.alias("temperature_c"),
        (temp_expr - F.lit(3.0)).alias("dew_point_c"),
        ((F.col("id") * F.lit(15)) % F.lit(360)).cast("int").alias("wind_dir_deg"),
        wind_expr.alias("wind_speed_ms"),
        (F.lit(1008.0) + (F.col("id") % F.lit(15)).cast("double")).alias("sea_level_pressure_hpa"),
        F.lit(1).alias("precip_period_hours"),
        precip_rate_expr.alias("precip_depth_mm"),
        precip_rate_expr.alias("precip_rate_mm_hr"),
        F.lit("1").alias("temp_qc"),
        F.lit("1").alias("dew_qc"),
        F.lit("1").alias("wind_qc"),
        F.lit("1").alias("slp_qc"),
        F.lit("1").alias("precip_qc"),
    )


def materialize_gold_table(
    spark: SparkSession,
    df: DataFrame,
    target_namespace: str,
    spec: IcebergTableSpec,
) -> Dict[str, Any]:
    """Create (or replace) a Gold Iceberg table and record build metrics."""
    full_table = f"{target_namespace}.{spec.short_name}"
    part_label = spec.partition_by or "UNPARTITIONED"
    print(f"\n--- Materializing {full_table} (PARTITIONED BY: {part_label}) ---")
    start_ts = time.perf_counter()

    spark.sql(f"DROP TABLE IF EXISTS {full_table}")
    spark.sql(spec.create_table_sql(target_namespace, if_not_exists=False))

    out_df = df.select(*spec.column_names)
    if spec.partition_by == "obs_year":
        out_df = out_df.repartition(F.col("obs_year")).sortWithinPartitions(F.col("obs_year"))

    out_df.writeTo(full_table).append()
    elapsed_sec = round(time.perf_counter() - start_ts, 3)

    meta_row = spark.sql(
        f"""
        SELECT
            COUNT(*) AS file_count,
            COALESCE(SUM(file_size_in_bytes), 0) AS total_bytes,
            COALESCE(SUM(record_count), 0) AS total_rows
        FROM {full_table}.files
        """
    ).collect()[0]

    return {
        "table_name": full_table,
        "partition_by": part_label,
        "row_count": int(meta_row["total_rows"]),
        "file_count": int(meta_row["file_count"]),
        "total_bytes": int(meta_row["total_bytes"]),
        "build_seconds": elapsed_sec,
    }


def write_summary_csv(path: str, rows: List[Dict[str, Any]]) -> None:
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    fieldnames = [
        "table_name",
        "partition_by",
        "row_count",
        "file_count",
        "total_bytes",
        "build_seconds",
    ]
    with open(path, "w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    print(f"\nSaved Gold analytics build summary CSV to: {path}")


def print_summary(rows: List[Dict[str, Any]]) -> None:
    print("\n=== ICEBERG GOLD ANALYTICS SUMMARY ===")
    header = f"{'Table':<44} {'Partition':<14} {'Rows':>10} {'Files':>7} {'Bytes':>12} {'Build(s)':>9}"
    print(header)
    print("-" * len(header))
    for r in rows:
        print(
            f"{r['table_name']:<44} {r['partition_by']:<14} "
            f"{r['row_count']:>10} {r['file_count']:>7} {r['total_bytes']:>12} {r['build_seconds']:>9.3f}"
        )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Compute and materialize all 5 Iceberg Gold analytics tables."
    )
    parser.add_argument(
        "--source-table",
        default="iceberg.silver.weather_observations",
        help="Source Silver Iceberg table (default: iceberg.silver.weather_observations).",
    )
    parser.add_argument(
        "--target-namespace",
        default="iceberg.gold",
        help="Target Gold Iceberg namespace (default: iceberg.gold).",
    )
    parser.add_argument(
        "--years",
        default="",
        help="Optional comma-separated list of obs_year values to process (e.g. '2015,2016,...,2024').",
    )
    parser.add_argument(
        "--min-baseline-years",
        type=int,
        default=DEFAULT_MIN_BASELINE_YEARS,
        help="Minimum baseline_years_count required to flag station Z-score anomalies (default: 5).",
    )
    parser.add_argument(
        "--output-csv",
        default="",
        help="Optional path to save Gold table build metrics as CSV.",
    )
    parser.add_argument(
        "--synthetic-test-rows",
        type=int,
        default=0,
        help="If > 0, generate multi-year synthetic silver rows for standalone smoke testing.",
    )
    parser.add_argument(
        "--cleanup",
        action="store_true",
        help="Drop temporary test tables & namespace after verification (ignored when target is iceberg.gold).",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = build_spark("noaa-gold-seasonal-anomalies")
    try:
        ensure_namespace(spark, args.target_namespace)

        if args.synthetic_test_rows > 0:
            print(f"Generating {args.synthetic_test_rows} synthetic multi-year silver rows for smoke test...")
            silver_df = build_synthetic_silver_df(spark, args.synthetic_test_rows)
        else:
            print(f"Reading source Silver table: {args.source_table}")
            silver_df = spark.table(args.source_table)

        if args.years.strip():
            years = [int(y.strip()) for y in args.years.split(",") if y.strip()]
            silver_df = silver_df.filter(F.col("obs_year").isin(years))
            print(f"Filtered obs_year IN {years}")

        silver_df = silver_df.cache()
        total_silver = silver_df.count()
        print(f"Silver input row count: {total_silver}")

        gold_dfs = compute_all_gold_tables(
            silver_df,
            min_baseline_years=args.min_baseline_years,
        )

        metrics: List[Dict[str, Any]] = []
        for short_name, spec in GOLD_TABLE_SPECS.items():
            metrics.append(
                materialize_gold_table(
                    spark=spark,
                    df=gold_dfs[short_name],
                    target_namespace=args.target_namespace,
                    spec=spec,
                )
            )

        anomaly_flagged = (
            spark.table(f"{args.target_namespace}.station_anomalies")
            .filter(F.col("is_anomaly") == F.lit(True))
            .count()
        )
        print(f"\nDetected {anomaly_flagged} anomalous station-month records (|Z| >= 2.0).")
        print_summary(metrics)

        if args.output_csv:
            write_summary_csv(args.output_csv, metrics)

        if args.cleanup:
            if args.target_namespace == "iceberg.gold":
                print("\nSkipping --cleanup because target namespace is production 'iceberg.gold'.")
            else:
                print(f"\nCleaning up temporary smoke-test namespace: {args.target_namespace}")
                for m in metrics:
                    spark.sql(f"DROP TABLE IF EXISTS {m['table_name']}")
                spark.sql(f"DROP NAMESPACE IF EXISTS {args.target_namespace}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
