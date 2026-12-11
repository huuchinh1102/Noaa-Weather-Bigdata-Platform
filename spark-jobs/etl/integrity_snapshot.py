#!/usr/bin/env python3
"""Create or compare deterministic table snapshots for fault-tolerance tests."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F

from common.spark_session import build_spark


DEFAULT_TABLES = [
    "iceberg.silver.stations",
    "iceberg.silver.weather_observations",
]


def parse_args():
    root = Path(__file__).resolve().parents[2]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tables", nargs="+", default=DEFAULT_TABLES)
    parser.add_argument(
        "--snapshot",
        default=str(root / "docs/experiment_results/integrity_snapshot.json"),
    )
    parser.add_argument("--compare", action="store_true")
    return parser.parse_args()


def snapshot_table(spark, table: str):
    frame = spark.read.table(table)
    columns = sorted(frame.columns)
    aggregate = frame.agg(
        F.count("*").alias("row_count"),
        F.sum(F.xxhash64(*[F.col(name) for name in columns]).cast("decimal(38,0)")).alias("hash_sum"),
    ).first()
    result = {
        "row_count": aggregate.row_count,
        "hash_sum": str(aggregate.hash_sum or 0),
        "columns": columns,
    }
    if {"station_id", "observation_ts"}.issubset(columns):
        result["distinct_keys"] = frame.select("station_id", "observation_ts").distinct().count()
        bounds = frame.agg(
            F.min("observation_ts").cast("string").alias("min_ts"),
            F.max("observation_ts").cast("string").alias("max_ts"),
        ).first()
        result["min_ts"], result["max_ts"] = bounds.min_ts, bounds.max_ts
    return result


def main():
    args = parse_args()
    spark = build_spark("noaa-integrity-snapshot")
    try:
        current = {table: snapshot_table(spark, table) for table in args.tables}
    finally:
        spark.stop()

    path = Path(args.snapshot)
    if args.compare:
        expected = json.loads(path.read_text(encoding="utf-8"))
        if current != expected:
            differences = {
                table: {"expected": expected.get(table), "actual": current.get(table)}
                for table in sorted(set(expected) | set(current))
                if expected.get(table) != current.get(table)
            }
            raise RuntimeError("Integrity mismatch: " + json.dumps(differences, indent=2))
        print(f"Integrity verified for {len(current)} table(s)")
    else:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(current, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        print(f"Snapshot written to {path}")


if __name__ == "__main__":
    main()
