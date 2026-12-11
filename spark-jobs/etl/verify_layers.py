#!/usr/bin/env python3
"""Reconcile NOAA row counts and invariants across Raw, Parquet, Silver and Gold."""

from __future__ import annotations

import argparse
import csv
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.utils import AnalysisException

from common.spark_session import build_spark
from common.transformations import WEATHER_COLUMNS


GOLD_TABLES = [
    "iceberg.gold.station_monthly_stats",
    "iceberg.gold.seasonal_regional_stats",
    "iceberg.gold.station_climatology_baseline",
    "iceberg.gold.station_anomalies",
    "iceberg.gold.extreme_events_summary",
]


def parse_args():
    root = Path(__file__).resolve().parents[2]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw-path", default="s3a://raw/noaa/csv/year=*/")
    parser.add_argument("--parquet-path", default="s3a://benchmarks/parquet/weather_observations/")
    parser.add_argument("--silver-table", default="iceberg.silver.weather_observations")
    parser.add_argument(
        "--output",
        default=str(root / "docs/experiment_results/layer_verification_summary.csv"),
    )
    return parser.parse_args()


def table_or_none(spark, name: str) -> DataFrame | None:
    try:
        return spark.read.table(name)
    except AnalysisException:
        return None


def count_by_year(df: DataFrame, layer: str):
    if "obs_year" not in df.columns:
        return [{"layer": layer, "scope": "TOTAL", "row_count": df.count()}]
    rows = [
        {"layer": layer, "scope": str(row.obs_year), "row_count": row.row_count}
        for row in df.groupBy("obs_year").count().withColumnRenamed("count", "row_count").collect()
    ]
    rows.append({"layer": layer, "scope": "TOTAL", "row_count": df.count()})
    return rows


def main():
    args = parse_args()
    spark = build_spark("noaa-layer-verification")
    try:
        raw = (
            spark.read.option("header", True)
            .option("mode", "PERMISSIVE")
            .csv(args.raw_path)
            .withColumn("obs_year", F.year(F.to_timestamp("DATE")))
        )
        parquet = spark.read.parquet(args.parquet_path)
        silver = spark.read.table(args.silver_table)

        missing_columns = sorted(set(WEATHER_COLUMNS) - set(silver.columns))
        if missing_columns:
            raise RuntimeError(f"Silver schema is missing columns: {missing_columns}")

        rows = []
        rows.extend(count_by_year(raw, "raw"))
        rows.extend(count_by_year(parquet, "parquet"))
        rows.extend(count_by_year(silver, "silver"))
        for table in GOLD_TABLES:
            frame = table_or_none(spark, table)
            if frame is not None:
                rows.extend(count_by_year(frame, table))

        duplicate_keys = (
            silver.groupBy("station_id", "observation_ts").count().filter(F.col("count") > 1).count()
        )
        orphan_stations = silver.join(
            spark.read.table("iceberg.silver.stations").select("station_id"),
            "station_id",
            "left_anti",
        ).count()
        invalid_bounds = silver.filter(
            (F.col("temperature_c").isNotNull() & ~F.col("temperature_c").between(-95.0, 65.0))
            | (F.col("dew_point_c").isNotNull() & ~F.col("dew_point_c").between(-100.0, 45.0))
            | (F.col("wind_speed_ms").isNotNull() & ~F.col("wind_speed_ms").between(0.0, 120.0))
            | (
                F.col("sea_level_pressure_hpa").isNotNull()
                & ~F.col("sea_level_pressure_hpa").between(850.0, 1100.0)
            )
            | (F.col("precip_depth_mm").isNotNull() & ~F.col("precip_depth_mm").between(0.0, 1000.0))
        ).count()

        silver_total = silver.count()
        parquet_total = parquet.count()
        rows.extend(
            [
                {"layer": "check", "scope": "parquet_silver_row_delta", "row_count": parquet_total - silver_total},
                {"layer": "check", "scope": "duplicate_station_timestamp_keys", "row_count": duplicate_keys},
                {"layer": "check", "scope": "orphan_station_ids", "row_count": orphan_stations},
                {"layer": "check", "scope": "out_of_bounds_values", "row_count": invalid_bounds},
            ]
        )

        output = Path(args.output)
        output.parent.mkdir(parents=True, exist_ok=True)
        with output.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=["layer", "scope", "row_count"])
            writer.writeheader()
            writer.writerows(sorted(rows, key=lambda row: (row["layer"], row["scope"])))

        failed = duplicate_keys or orphan_stations or invalid_bounds or parquet_total != silver_total
        if failed:
            raise RuntimeError(f"Layer verification failed; inspect {output}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
