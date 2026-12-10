#!/usr/bin/env python3
"""Transform NOAA raw CSV into contract-compatible plain Parquet."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.spark_session import build_spark
from common.transformations import read_stations, transform_weather


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw-path", default="s3a://raw/noaa/csv/year=*/")
    parser.add_argument("--stations-path", default="s3a://raw/noaa/metadata/isd-history.csv")
    parser.add_argument("--output", default="s3a://benchmarks/parquet/weather_observations/")
    parser.add_argument("--start-year", type=int, default=2005)
    parser.add_argument("--end-year", type=int, default=2024)
    parser.add_argument("--mode", choices=["overwrite", "append"], default="overwrite")
    return parser.parse_args()


def main():
    args = parse_args()
    if args.start_year > args.end_year:
        raise ValueError("start-year must not exceed end-year")
    spark = build_spark("noaa-raw-to-parquet")
    try:
        raw = spark.read.option("header", True).option("mode", "PERMISSIVE").csv(args.raw_path)
        stations = read_stations(spark, args.stations_path)
        weather, _ = transform_weather(raw, stations, args.start_year, args.end_year)
        (
            weather.write.mode(args.mode)
            .option("compression", "snappy")
            .partitionBy("obs_year", "obs_month")
            .parquet(args.output)
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
