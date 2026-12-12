"""Build Iceberg tables with 4 partitioning layouts for Experiment 2 (Partitioning).

Layouts defined in docs/INTERFACE_CONTRACT.md (Section 4.3):
  - ym              -> <ns>.obs_part_ym            PARTITIONED BY (obs_year, obs_month)
  - ym_region       -> <ns>.obs_part_ym_region     PARTITIONED BY (obs_year, obs_month, region)
  - ym_spatial      -> <ns>.obs_part_ym_spatial    PARTITIONED BY (obs_year, obs_month, truncate(2, geohash_4))
  - overpartitioned -> <ns>.obs_overpartitioned    PARTITIONED BY (obs_year, obs_month, obs_date, country_code)
"""

import argparse
import csv
import os
import time
from typing import Any, Dict, List, Optional, Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


LAYOUT_SPECS: Dict[str, Tuple[str, str, List[str]]] = {
    "ym": (
        "obs_part_ym",
        "obs_year, obs_month",
        ["obs_year", "obs_month"],
    ),
    "ym_region": (
        "obs_part_ym_region",
        "obs_year, obs_month, region",
        ["obs_year", "obs_month", "region"],
    ),
    "ym_spatial": (
        "obs_part_ym_spatial",
        "obs_year, obs_month, truncate(2, geohash_4)",
        ["obs_year", "obs_month", "geohash_4"],
    ),
    "overpartitioned": (
        "obs_overpartitioned",
        "obs_year, obs_month, obs_date, country_code",
        ["obs_year", "obs_month", "obs_date", "country_code"],
    ),
}

SILVER_COLUMNS_DDL = """
    station_id STRING,
    observation_ts TIMESTAMP,
    obs_date DATE,
    obs_year INT,
    obs_month INT,
    obs_season STRING,
    report_type STRING,
    latitude DOUBLE,
    longitude DOUBLE,
    elevation_m DOUBLE,
    country_code STRING,
    region STRING,
    geohash_4 STRING,
    temperature_c DOUBLE,
    dew_point_c DOUBLE,
    wind_dir_deg INT,
    wind_speed_ms DOUBLE,
    sea_level_pressure_hpa DOUBLE,
    precip_period_hours INT,
    precip_depth_mm DOUBLE,
    precip_rate_mm_hr DOUBLE,
    temp_qc STRING,
    dew_qc STRING,
    wind_qc STRING,
    slp_qc STRING,
    precip_qc STRING
"""


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Create and measure 4 Iceberg partitioning layouts from silver observations."
    )
    parser.add_argument(
        "--source-table",
        default="iceberg.silver.weather_observations",
        help="Source Iceberg table (default: iceberg.silver.weather_observations).",
    )
    parser.add_argument(
        "--target-namespace",
        default="iceberg.exp",
        help="Target Iceberg namespace (default: iceberg.exp).",
    )
    parser.add_argument(
        "--years",
        default="",
        help="Optional comma-separated list of obs_year values to include (e.g. '2022,2023').",
    )
    parser.add_argument(
        "--layouts",
        default="ym,ym_region,ym_spatial,overpartitioned",
        help="Comma-separated layout keys to build.",
    )
    parser.add_argument(
        "--output-csv",
        default="",
        help="Optional path to save layout build & file-count metrics as CSV.",
    )
    parser.add_argument(
        "--synthetic-test-rows",
        type=int,
        default=0,
        help="If > 0, generate synthetic rows matching silver schema for smoke testing.",
    )
    parser.add_argument(
        "--cleanup",
        action="store_true",
        help="Drop created test tables and namespace after verification (only when namespace != iceberg.exp).",
    )
    return parser.parse_args()


def build_synthetic_silver_df(spark: SparkSession, num_rows: int) -> DataFrame:
    """Generate a synthetic DataFrame matching the 26 columns of iceberg.silver.weather_observations."""
    regions = F.array(
        F.lit("NA"), F.lit("EU"), F.lit("AS"), F.lit("SA"),
        F.lit("AF"), F.lit("OC"), F.lit("AN"), F.lit("OTHER"),
    )
    countries = F.array(
        F.lit("US"), F.lit("UK"), F.lit("VM"), F.lit("JA"),
        F.lit("FR"), F.lit("GM"), F.lit("BR"), F.lit("AS"),
        F.lit("SF"), F.lit("CA"), F.lit("IN"), F.lit("CH"),
    )
    geohashes = F.array(
        F.lit("w7er"), F.lit("9q8y"), F.lit("u33d"), F.lit("xn76"),
        F.lit("6gkz"), F.lit("kpq1"), F.lit("r3gx"), F.lit("dr5r"),
    )

    base = spark.range(0, num_rows).withColumn(
        "obs_year", F.lit(2022) + (F.col("id") % F.lit(2)).cast("int")
    ).withColumn(
        "obs_month", (F.lit(1) + ((F.col("id") / F.lit(2)).cast("int") % F.lit(6))).cast("int")
    ).withColumn(
        "obs_day", (F.lit(1) + ((F.col("id") / F.lit(12)).cast("int") % F.lit(10))).cast("int")
    ).withColumn(
        "obs_hour", (F.col("id") % F.lit(24)).cast("int")
    )

    df = base.select(
        F.format_string("010%03d99999", (F.col("id") % F.lit(50)).cast("int")).alias("station_id"),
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
        F.when(F.col("obs_month").isin(12, 1, 2), F.lit("DJF"))
        .when(F.col("obs_month").isin(3, 4, 5), F.lit("MAM"))
        .when(F.col("obs_month").isin(6, 7, 8), F.lit("JJA"))
        .otherwise(F.lit("SON"))
        .alias("obs_season"),
        F.lit("FM-15").alias("report_type"),
        (F.lit(-60.0) + (F.col("id") % F.lit(120)).cast("double")).alias("latitude"),
        (F.lit(-150.0) + (F.col("id") % F.lit(300)).cast("double")).alias("longitude"),
        F.lit(15.0).alias("elevation_m"),
        countries[(F.col("id") % F.size(countries)).cast("int")].alias("country_code"),
        regions[(F.col("id") % F.size(regions)).cast("int")].alias("region"),
        geohashes[(F.col("id") % F.size(geohashes)).cast("int")].alias("geohash_4"),
        (F.lit(-5.0) + (F.col("id") % F.lit(45)).cast("double")).alias("temperature_c"),
        (F.lit(-8.0) + (F.col("id") % F.lit(30)).cast("double")).alias("dew_point_c"),
        ((F.col("id") * F.lit(15)) % F.lit(360)).cast("int").alias("wind_dir_deg"),
        ((F.col("id") % F.lit(250)).cast("double") / F.lit(10.0)).alias("wind_speed_ms"),
        (F.lit(990.0) + (F.col("id") % F.lit(40)).cast("double")).alias("sea_level_pressure_hpa"),
        F.lit(1).alias("precip_period_hours"),
        ((F.col("id") % F.lit(50)).cast("double") / F.lit(10.0)).alias("precip_depth_mm"),
        ((F.col("id") % F.lit(50)).cast("double") / F.lit(10.0)).alias("precip_rate_mm_hr"),
        F.lit("1").alias("temp_qc"),
        F.lit("1").alias("dew_qc"),
        F.lit("1").alias("wind_qc"),
        F.lit("1").alias("slp_qc"),
        F.lit("1").alias("precip_qc"),
    )
    return df


def load_source_df(spark: SparkSession, args: argparse.Namespace) -> DataFrame:
    if args.synthetic_test_rows > 0:
        print(f"Generating {args.synthetic_test_rows} synthetic silver rows for smoke test...")
        df = build_synthetic_silver_df(spark, args.synthetic_test_rows)
    else:
        print(f"Reading source table: {args.source_table}")
        df = spark.table(args.source_table)

    if args.years.strip():
        years = [int(y.strip()) for y in args.years.split(",") if y.strip()]
        df = df.filter(F.col("obs_year").isin(years))
        print(f"Filtered obs_year IN {years}")

    return df


def create_and_populate_layout(
    spark: SparkSession,
    source_df: DataFrame,
    target_namespace: str,
    layout_key: str,
) -> Dict[str, Any]:
    table_short, partition_expr, sort_cols = LAYOUT_SPECS[layout_key]
    full_table = f"{target_namespace}.{table_short}"

    print(f"\n--- Building [{layout_key}] -> {full_table} PARTITIONED BY ({partition_expr}) ---")
    start_ts = time.perf_counter()

    spark.sql(f"DROP TABLE IF EXISTS {full_table}")
    spark.sql(
        f"""
        CREATE TABLE {full_table} (
            {SILVER_COLUMNS_DDL}
        )
        USING iceberg
        PARTITIONED BY ({partition_expr})
        TBLPROPERTIES (
            'write.format.default' = 'parquet',
            'write.parquet.compression-codec' = 'snappy',
            'write.distribution-mode' = 'none',
            'write.parquet.row-group-size-bytes' = '16777216'
        )
        """
    )

    # Sort within partitions on the exact partition keys so Iceberg's ClusteredDataWriter
    # keeps only 1 Parquet writer open per task instead of blowing executor Java heap.
    if layout_key == "overpartitioned":
        ordered_df = source_df.repartition(
            32, F.col("obs_year"), F.col("obs_month"), F.col("obs_date")
        ).sortWithinPartitions(*[F.col(c) for c in sort_cols])
    elif layout_key == "ym_spatial":
        ordered_df = source_df.repartition(
            *[F.col(c) for c in sort_cols[:2]]
        ).sortWithinPartitions(
            F.col("obs_year"), F.col("obs_month"), F.expr("substring(geohash_4, 1, 2)")
        )
    else:
        ordered_df = source_df.repartition(*[F.col(c) for c in sort_cols[:2]]).sortWithinPartitions(
            *[F.col(c) for c in sort_cols]
        )
    ordered_df.writeTo(full_table).option("fanout-enabled", "false").append()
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

    file_count = int(meta_row["file_count"])
    total_bytes = int(meta_row["total_bytes"])
    total_rows = int(meta_row["total_rows"])
    avg_file_kb = round((total_bytes / 1024.0) / file_count, 2) if file_count > 0 else 0.0

    return {
        "layout": layout_key,
        "table_name": full_table,
        "partition_by": partition_expr,
        "build_seconds": elapsed_sec,
        "file_count": file_count,
        "total_bytes": total_bytes,
        "avg_file_kb": avg_file_kb,
        "total_rows": total_rows,
    }


def write_metrics_csv(path: str, rows: List[Dict[str, Any]]) -> None:
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    fieldnames = [
        "layout",
        "table_name",
        "partition_by",
        "build_seconds",
        "file_count",
        "total_bytes",
        "avg_file_kb",
        "total_rows",
    ]
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    print(f"\nSaved layout metrics CSV to: {path}")


def print_summary(rows: List[Dict[str, Any]]) -> None:
    print("\n=== ICEBERG PARTITIONING LAYOUT SUMMARY ===")
    header = (
        f"{'Layout':<16} {'Table':<34} {'Files':>8} "
        f"{'Bytes':>12} {'Avg KB':>10} {'Rows':>10} {'Build(s)':>9}"
    )
    print(header)
    print("-" * len(header))
    for r in rows:
        print(
            f"{r['layout']:<16} {r['table_name']:<34} {r['file_count']:>8} "
            f"{r['total_bytes']:>12} {r['avg_file_kb']:>10.2f} {r['total_rows']:>10} {r['build_seconds']:>9.3f}"
        )


def main() -> None:
    args = parse_args()
    selected_layouts = [k.strip() for k in args.layouts.split(",") if k.strip()]
    unknown = [k for k in selected_layouts if k not in LAYOUT_SPECS]
    if unknown:
        raise ValueError(f"Unknown layout(s): {unknown}. Valid options: {list(LAYOUT_SPECS.keys())}")

    spark = SparkSession.builder.appName("noaa-iceberg-partition-layouts").getOrCreate()
    try:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {args.target_namespace}")
        source_df = load_source_df(spark, args)
        source_count = source_df.count()
        print(f"Source row count to materialize: {source_count}")

        results: List[Dict[str, Any]] = []
        for layout_key in selected_layouts:
            results.append(create_and_populate_layout(spark, source_df, args.target_namespace, layout_key))

        print_summary(results)
        if args.output_csv:
            write_metrics_csv(args.output_csv, results)

        if args.cleanup:
            if args.target_namespace == "iceberg.exp":
                print("\nSkipping --cleanup because target namespace is production 'iceberg.exp'.")
            else:
                print(f"\nCleaning up temporary test namespace: {args.target_namespace}")
                for r in results:
                    spark.sql(f"DROP TABLE IF EXISTS {r['table_name']}")
                spark.sql(f"DROP NAMESPACE IF EXISTS {args.target_namespace}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
