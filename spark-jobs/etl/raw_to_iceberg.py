#!/usr/bin/env python3
"""Create the locked Iceberg Silver tables and mandatory DQ artifacts."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F

from common.data_quality import quality_summary, write_quality_report
from common.spark_session import build_spark
from common.transformations import read_stations, transform_weather


def parse_args():
    root = Path(__file__).resolve().parents[2]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw-path", default="s3a://raw/noaa/csv/year=*/")
    parser.add_argument("--stations-path", default="s3a://raw/noaa/metadata/isd-history.csv")
    parser.add_argument("--start-year", type=int, default=2005)
    parser.add_argument("--end-year", type=int, default=2024)
    parser.add_argument("--mode", choices=["replace", "append"], default="replace")
    parser.add_argument("--dq-csv", default=str(root / "docs/experiment_results/data_quality_summary.csv"))
    parser.add_argument("--dq-markdown", default=str(root / "docs/data_quality_report.md"))
    return parser.parse_args()


def main():
    args = parse_args()
    if args.start_year > args.end_year:
        raise ValueError("start-year must not exceed end-year")
    spark = build_spark("noaa-raw-to-iceberg")
    try:
        raw = spark.read.option("header", True).option("mode", "PERMISSIVE").csv(args.raw_path)
        stations = read_stations(spark, args.stations_path).cache()
        weather, audit = transform_weather(raw, stations, args.start_year, args.end_year)
        audit = audit.cache()
        spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.silver")
        if args.mode == "replace":
            stations.writeTo("iceberg.silver.stations").using("iceberg").createOrReplace()
            (
                weather.writeTo("iceberg.silver.weather_observations")
                .using("iceberg")
                .partitionedBy(F.col("obs_year"), F.col("obs_month"))
                .createOrReplace()
            )
        else:
            # Station metadata is a current dimension snapshot, not an event log.
            stations.writeTo("iceberg.silver.stations").using("iceberg").createOrReplace()
            weather.writeTo("iceberg.silver.weather_observations").append()
        write_quality_report(quality_summary(audit), args.dq_csv, args.dq_markdown)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
