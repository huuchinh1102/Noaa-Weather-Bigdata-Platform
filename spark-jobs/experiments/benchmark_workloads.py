"""PySpark benchmark workload engine covering all 5 System Experiments (Topic 6).

Modes:
  - storage         : Compare Raw CSV vs Plain Parquet vs Iceberg (size, ETL time, scan latency).
  - partitioning    : Query 4 Iceberg partition layouts + dump Spark EXPLAIN FORMATTED plans.
  - scale_out       : Run heavy temporal aggregation across 1 -> 2 -> 4 executors & compute speedup.
  - data_scale      : Run heavy temporal aggregation across increasing data scale tiers.
  - fault_tolerance : Run multi-stage shuffle aggregation with deterministic checksum verification.
"""

import argparse
import csv
import os
import sys
import time
from typing import Any, Dict, List, Optional, Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from partition_layouts import (  # noqa: E402
    LAYOUT_SPECS,
    SILVER_COLUMNS_DDL,
    build_synthetic_silver_df,
    create_and_populate_layout,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run NOAA Big Data system benchmark workloads.")
    parser.add_argument(
        "--mode",
        required=True,
        choices=["storage", "partitioning", "scale_out", "data_scale", "fault_tolerance"],
    )
    parser.add_argument("--source-table", default="iceberg.silver.weather_observations")
    parser.add_argument("--raw-path", default="s3a://raw/noaa/csv/")
    parser.add_argument("--parquet-path", default="s3a://benchmarks/parquet/weather_observations/")
    parser.add_argument("--target-namespace", default="iceberg.exp")
    parser.add_argument("--years", default="")
    parser.add_argument("--query-year", type=int, default=2023)
    parser.add_argument("--query-month", type=int, default=2)
    parser.add_argument("--scale-label", default="full")
    parser.add_argument("--run-type", default="baseline")
    parser.add_argument("--executors", type=int, default=2)
    parser.add_argument("--repartition", type=int, default=16)
    parser.add_argument("--task-sleep-ms", type=int, default=0)
    parser.add_argument("--synthetic-test-rows", type=int, default=0)
    parser.add_argument("--output-csv", default="")
    parser.add_argument("--plan-dir", default="")
    parser.add_argument("--cleanup", action="store_true")
    return parser.parse_args()


def _hadoop_fs_summary(spark: SparkSession, s3a_path: str) -> Tuple[int, int]:
    """Return (file_count, total_bytes) for an s3a:// directory using Hadoop FileSystem."""
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    uri = jvm.java.net.URI(s3a_path)
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, conf)
    path_obj = jvm.org.apache.hadoop.fs.Path(s3a_path)
    if not fs.exists(path_obj):
        return 0, 0
    summary = fs.getContentSummary(path_obj)
    return int(summary.getFileCount()), int(summary.getLength())


def _hadoop_fs_delete(spark: SparkSession, s3a_path: str) -> None:
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    uri = jvm.java.net.URI(s3a_path)
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, conf)
    path_obj = jvm.org.apache.hadoop.fs.Path(s3a_path)
    if fs.exists(path_obj):
        fs.delete(path_obj, True)


def _write_csv(path: str, fieldnames: List[str], rows: List[Dict[str, Any]]) -> None:
    if not path:
        return
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def _read_csv_rows(path: str) -> List[Dict[str, str]]:
    if not path or not os.path.exists(path):
        return []
    with open(path, "r", newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def _filter_years(df: DataFrame, years_arg: str) -> DataFrame:
    if years_arg.strip():
        years = [int(y.strip()) for y in years_arg.split(",") if y.strip()]
        return df.filter(F.col("obs_year").isin(years))
    return df


def _run_heavy_aggregation(df: DataFrame) -> int:
    """Execute a heavy distributed temporal + regional + station aggregation and return input row count."""
    agg_df = df.groupBy("obs_year", "obs_month", "region", "station_id").agg(
        F.count("*").alias("obs_count"),
        F.avg("temperature_c").alias("avg_temp"),
        F.min("temperature_c").alias("min_temp"),
        F.max("temperature_c").alias("max_temp"),
        F.stddev("temperature_c").alias("std_temp"),
        F.max("wind_speed_ms").alias("max_wind"),
    )
    row = agg_df.agg(F.coalesce(F.sum("obs_count"), F.lit(0)).alias("total_rows")).collect()[0]
    return int(row["total_rows"])


def run_storage_mode(spark: SparkSession, args: argparse.Namespace) -> None:
    """Experiment 1: Compare Raw CSV vs Plain Parquet vs Apache Iceberg."""
    is_smoke = args.synthetic_test_rows > 0
    raw_path = "s3a://benchmarks/_smoke_storage/raw_csv/" if is_smoke else args.raw_path
    parquet_path = "s3a://benchmarks/_smoke_storage/plain_parquet/" if is_smoke else args.parquet_path
    iceberg_ns = "iceberg.exp_smoke" if is_smoke else args.source_table.rsplit(".", 1)[0]
    iceberg_table = "iceberg.exp_smoke.storage_bench" if is_smoke else args.source_table

    etl_times: Dict[str, Optional[float]] = {"raw_csv": None, "plain_parquet": None, "iceberg": None}

    if is_smoke:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {iceberg_ns}")
        src_df = build_synthetic_silver_df(spark, args.synthetic_test_rows).repartition(4).cache()
        src_df.count()

        _hadoop_fs_delete(spark, "s3a://benchmarks/_smoke_storage/")
        spark.sql(f"DROP TABLE IF EXISTS {iceberg_table}")

        t0 = time.perf_counter()
        src_df.write.mode("overwrite").option("header", "true").csv(raw_path)
        etl_times["raw_csv"] = round(time.perf_counter() - t0, 3)

        t0 = time.perf_counter()
        src_df.write.mode("overwrite").partitionBy("obs_year", "obs_month").option(
            "compression", "snappy"
        ).parquet(parquet_path)
        etl_times["plain_parquet"] = round(time.perf_counter() - t0, 3)

        t0 = time.perf_counter()
        spark.sql(
            f"""
            CREATE TABLE {iceberg_table} (
                {SILVER_COLUMNS_DDL}
            )
            USING iceberg
            PARTITIONED BY (obs_year, obs_month)
            TBLPROPERTIES (
                'write.format.default' = 'parquet',
                'write.parquet.compression-codec' = 'snappy'
            )
            """
        )
        src_df.sortWithinPartitions("obs_year", "obs_month").writeTo(iceberg_table).append()
        etl_times["iceberg"] = round(time.perf_counter() - t0, 3)
        src_df.unpersist()

    results: List[Dict[str, Any]] = []
    try:
        # 1. Raw CSV scan
        raw_files, raw_bytes = _hadoop_fs_summary(spark, raw_path)
        t0 = time.perf_counter()
        raw_df = spark.read.option("header", "true").csv(raw_path)
        if "temperature_c" in raw_df.columns:
            raw_rows = (
                raw_df.withColumn("temp_num", F.col("temperature_c").cast("double"))
                .withColumn("wind_num", F.col("wind_speed_ms").cast("double"))
                .groupBy("obs_year", "obs_month", "region")
                .agg(
                    F.count("*").alias("cnt"),
                    F.avg("temp_num").alias("avg_temp"),
                    F.max("wind_num").alias("max_wind"),
                )
                .agg(F.coalesce(F.sum("cnt"), F.lit(0)).alias("total_rows"))
                .collect()[0]["total_rows"]
            )
        else:
            raw_rows = (
                raw_df.select("STATION", "DATE", "TMP", "WND")
                .filter(F.col("DATE").isNotNull())
                .groupBy(F.substring(F.col("DATE"), 1, 7))
                .agg(F.count("*").alias("cnt"))
                .agg(F.coalesce(F.sum("cnt"), F.lit(0)).alias("total_rows"))
                .collect()[0]["total_rows"]
            )
        raw_scan_s = round(time.perf_counter() - t0, 3)
        results.append(_format_storage_row("raw_csv", raw_path, raw_files, raw_bytes, int(raw_rows), etl_times["raw_csv"], raw_scan_s))

        # 2. Plain Parquet scan
        pq_files, pq_bytes = _hadoop_fs_summary(spark, parquet_path)
        t0 = time.perf_counter()
        pq_df = spark.read.parquet(parquet_path)
        pq_rows = (
            pq_df.groupBy("obs_year", "obs_month", "region")
            .agg(
                F.count("*").alias("cnt"),
                F.avg("temperature_c").alias("avg_temp"),
                F.max("wind_speed_ms").alias("max_wind"),
            )
            .agg(F.coalesce(F.sum("cnt"), F.lit(0)).alias("total_rows"))
            .collect()[0]["total_rows"]
        )
        pq_scan_s = round(time.perf_counter() - t0, 3)
        results.append(_format_storage_row("plain_parquet", parquet_path, pq_files, pq_bytes, int(pq_rows), etl_times["plain_parquet"], pq_scan_s))

        # 3. Apache Iceberg scan
        ice_meta = spark.sql(
            f"SELECT COUNT(*) AS file_count, COALESCE(SUM(file_size_in_bytes), 0) AS total_bytes FROM {iceberg_table}.files"
        ).collect()[0]
        ice_files, ice_bytes = int(ice_meta["file_count"]), int(ice_meta["total_bytes"])
        t0 = time.perf_counter()
        ice_rows = (
            spark.table(iceberg_table)
            .groupBy("obs_year", "obs_month", "region")
            .agg(
                F.count("*").alias("cnt"),
                F.avg("temperature_c").alias("avg_temp"),
                F.max("wind_speed_ms").alias("max_wind"),
            )
            .agg(F.coalesce(F.sum("cnt"), F.lit(0)).alias("total_rows"))
            .collect()[0]["total_rows"]
        )
        ice_scan_s = round(time.perf_counter() - t0, 3)
        results.append(_format_storage_row("iceberg", iceberg_table, ice_files, ice_bytes, int(ice_rows), etl_times["iceberg"], ice_scan_s))
    finally:
        if is_smoke:
            _hadoop_fs_delete(spark, "s3a://benchmarks/_smoke_storage/")
            spark.sql(f"DROP TABLE IF EXISTS {iceberg_table}")
            spark.sql(f"DROP NAMESPACE IF EXISTS {iceberg_ns}")

    print("\n=== EXPERIMENT 1: STORAGE FORMAT COMPARISON ===")
    header = f"{'Format':<15} {'Files':>8} {'Size(MB)':>10} {'Rows':>10} {'Write(s)':>10} {'Scan(s)':>9} {'Rows/s':>12}"
    print(header)
    print("-" * len(header))
    for r in results:
        print(
            f"{r['format']:<15} {r['file_count']:>8} {r['size_mb']:>10.3f} {r['row_count']:>10} "
            f"{str(r['write_seconds']):>10} {r['scan_seconds']:>9.3f} {r['throughput_rows_per_sec']:>12.1f}"
        )

    _write_csv(
        args.output_csv,
        ["format", "location", "file_count", "total_bytes", "size_mb", "row_count", "write_seconds", "scan_seconds", "throughput_rows_per_sec", "throughput_mb_per_sec"],
        results,
    )


def _format_storage_row(
    fmt: str,
    location: str,
    file_count: int,
    total_bytes: int,
    row_count: int,
    write_seconds: Optional[float],
    scan_seconds: float,
) -> Dict[str, Any]:
    size_mb = round(total_bytes / (1024.0 * 1024.0), 4)
    rows_per_s = round(row_count / scan_seconds, 2) if scan_seconds > 0 else 0.0
    mb_per_s = round(size_mb / scan_seconds, 4) if scan_seconds > 0 else 0.0
    return {
        "format": fmt,
        "location": location,
        "file_count": file_count,
        "total_bytes": total_bytes,
        "size_mb": size_mb,
        "row_count": row_count,
        "write_seconds": write_seconds if write_seconds is not None else "N/A",
        "scan_seconds": scan_seconds,
        "throughput_rows_per_sec": rows_per_s,
        "throughput_mb_per_sec": mb_per_s,
    }


def run_partitioning_mode(spark: SparkSession, args: argparse.Namespace) -> None:
    """Experiment 2: Benchmark 4 Iceberg partitioning layouts + dump Spark EXPLAIN FORMATTED plans."""
    is_smoke = args.synthetic_test_rows > 0
    ns = "iceberg.exp_smoke" if is_smoke else args.target_namespace
    layout_keys = list(LAYOUT_SPECS.keys())

    if is_smoke:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}")
        src_df = build_synthetic_silver_df(spark, args.synthetic_test_rows).cache()
        src_df.count()
        for lk in layout_keys:
            create_and_populate_layout(spark, src_df, ns, lk)
        src_df.unpersist()

    results: List[Dict[str, Any]] = []
    try:
        if args.plan_dir:
            os.makedirs(args.plan_dir, exist_ok=True)

        for lk in layout_keys:
            short_name, partition_expr, _ = LAYOUT_SPECS[lk]
            full_table = f"{ns}.{short_name}"
            meta = spark.sql(
                f"SELECT COUNT(*) AS file_count, COALESCE(SUM(file_size_in_bytes), 0) AS total_bytes FROM {full_table}.files"
            ).collect()[0]

            query_sql = f"""
                SELECT obs_year, obs_month, region,
                       COUNT(*) AS obs_count,
                       ROUND(AVG(temperature_c), 2) AS avg_temp_c
                FROM {full_table}
                WHERE obs_year = {args.query_year}
                  AND obs_month = {args.query_month}
                  AND region IN ('AS', 'NA')
                  AND (geohash_4 LIKE 'w7%' OR geohash_4 LIKE 'u3%')
                GROUP BY obs_year, obs_month, region
            """

            if args.plan_dir:
                plan_text = spark.sql(f"EXPLAIN FORMATTED {query_sql}").collect()[0][0]
                with open(os.path.join(args.plan_dir, f"{lk}_spark_explain.txt"), "w", encoding="utf-8") as fh:
                    fh.write(plan_text)

            t0 = time.perf_counter()
            out_rows = spark.sql(query_sql).collect()
            query_sec = round(time.perf_counter() - t0, 3)

            matched_obs = int(sum(r["obs_count"] for r in out_rows)) if out_rows else 0
            results.append(
                {
                    "layout": lk,
                    "table_name": full_table,
                    "partition_by": partition_expr,
                    "file_count": int(meta["file_count"]),
                    "total_bytes": int(meta["total_bytes"]),
                    "query_seconds": query_sec,
                    "rows_returned": matched_obs,
                }
            )
    finally:
        if is_smoke and args.cleanup and ns != "iceberg.exp":
            for lk in layout_keys:
                short_name, _, _ = LAYOUT_SPECS[lk]
                spark.sql(f"DROP TABLE IF EXISTS {ns}.{short_name}")
            spark.sql(f"DROP NAMESPACE IF EXISTS {ns}")

    print("\n=== EXPERIMENT 2: ICEBERG PARTITIONING QUERY BENCHMARK ===")
    header = f"{'Layout':<16} {'Files':>8} {'Bytes':>12} {'Query(s)':>10} {'MatchedRows':>12}"
    print(header)
    print("-" * len(header))
    for r in results:
        print(
            f"{r['layout']:<16} {r['file_count']:>8} {r['total_bytes']:>12} "
            f"{r['query_seconds']:>10.3f} {r['rows_returned']:>12}"
        )

    _write_csv(
        args.output_csv,
        ["layout", "table_name", "partition_by", "file_count", "total_bytes", "query_seconds", "rows_returned"],
        results,
    )


def run_scale_out_mode(spark: SparkSession, args: argparse.Namespace) -> None:
    """Experiment 3: Measure runtime & throughput for 1 -> 2 -> 4 Spark executors."""
    if args.synthetic_test_rows > 0:
        df = build_synthetic_silver_df(spark, args.synthetic_test_rows).repartition(args.repartition)
    else:
        df = _filter_years(spark.table(args.source_table), args.years)

    t0 = time.perf_counter()
    row_count = _run_heavy_aggregation(df)
    runtime_sec = round(time.perf_counter() - t0, 3)
    throughput = round(row_count / runtime_sec, 2) if runtime_sec > 0 else 0.0

    existing = _read_csv_rows(args.output_csv)
    rows: List[Dict[str, Any]] = [
        {
            "executors": int(r["executors"]),
            "row_count": int(r["row_count"]),
            "runtime_seconds": float(r["runtime_seconds"]),
            "throughput_rows_per_sec": float(r["throughput_rows_per_sec"]),
            "speedup_vs_1": 1.0,
        }
        for r in existing
    ]
    rows.append(
        {
            "executors": args.executors,
            "row_count": row_count,
            "runtime_seconds": runtime_sec,
            "throughput_rows_per_sec": throughput,
            "speedup_vs_1": 1.0,
        }
    )

    base_times = [r["runtime_seconds"] for r in rows if r["executors"] == 1]
    base_time = base_times[0] if base_times else None
    for r in rows:
        r["speedup_vs_1"] = round(base_time / r["runtime_seconds"], 3) if (base_time and r["runtime_seconds"] > 0) else 1.0

    _write_csv(
        args.output_csv,
        ["executors", "row_count", "runtime_seconds", "throughput_rows_per_sec", "speedup_vs_1"],
        rows,
    )

    print(
        f"\n[Scale-Out] executors={args.executors} rows={row_count} "
        f"runtime={runtime_sec}s throughput={throughput} rows/s"
    )


def run_data_scale_mode(spark: SparkSession, args: argparse.Namespace) -> None:
    """Experiment 4: Measure runtime & throughput across increasing dataset sizes."""
    if args.synthetic_test_rows > 0:
        df = build_synthetic_silver_df(spark, args.synthetic_test_rows).repartition(args.repartition)
    else:
        df = _filter_years(spark.table(args.source_table), args.years)

    t0 = time.perf_counter()
    row_count = _run_heavy_aggregation(df)
    runtime_sec = round(time.perf_counter() - t0, 3)
    throughput = round(row_count / runtime_sec, 2) if runtime_sec > 0 else 0.0

    existing = _read_csv_rows(args.output_csv)
    rows: List[Dict[str, Any]] = [
        {
            "scale_label": r["scale_label"],
            "years": r["years"],
            "row_count": int(r["row_count"]),
            "runtime_seconds": float(r["runtime_seconds"]),
            "throughput_rows_per_sec": float(r["throughput_rows_per_sec"]),
        }
        for r in existing
    ]
    rows.append(
        {
            "scale_label": args.scale_label,
            "years": args.years if args.years.strip() else "all",
            "row_count": row_count,
            "runtime_seconds": runtime_sec,
            "throughput_rows_per_sec": throughput,
        }
    )

    _write_csv(
        args.output_csv,
        ["scale_label", "years", "row_count", "runtime_seconds", "throughput_rows_per_sec"],
        rows,
    )

    print(
        f"\n[Data-Scale] label={args.scale_label} years={args.years or 'all'} "
        f"rows={row_count} runtime={runtime_sec}s throughput={throughput} rows/s"
    )


def run_fault_tolerance_mode(spark: SparkSession, args: argparse.Namespace) -> None:
    """Experiment 5: Multi-stage shuffle aggregation for executor-kill & checksum consistency test."""
    if args.synthetic_test_rows > 0:
        df = build_synthetic_silver_df(spark, args.synthetic_test_rows).repartition(args.repartition)
    else:
        df = _filter_years(spark.table(args.source_table), args.years).repartition(args.repartition)

    schema = df.schema
    sleep_ms = args.task_sleep_ms

    t0 = time.perf_counter()
    if sleep_ms > 0:
        def _delay_partition(iterator: Any) -> Any:
            import time as _t
            _t.sleep(sleep_ms / 1000.0)
            return iterator

        delayed_rdd = df.rdd.mapPartitions(_delay_partition)
        work_df = spark.createDataFrame(delayed_rdd, schema=schema)
    else:
        work_df = df

    agg_df = work_df.groupBy("obs_year", "obs_month", "region").agg(
        F.count("*").alias("cnt"),
        F.sum("temperature_c").alias("sum_temp"),
    )
    summary = agg_df.agg(
        F.coalesce(F.sum("cnt"), F.lit(0)).alias("row_count"),
        F.round(F.coalesce(F.sum("sum_temp"), F.lit(0.0)), 2).alias("checksum_temp_sum"),
    ).collect()[0]

    runtime_sec = round(time.perf_counter() - t0, 3)
    row_count = int(summary["row_count"])
    checksum = float(summary["checksum_temp_sum"])

    existing = _read_csv_rows(args.output_csv)
    rows: List[Dict[str, Any]] = [
        {
            "run_type": r["run_type"],
            "executors": int(r["executors"]),
            "row_count": int(r["row_count"]),
            "checksum_temp_sum": float(r["checksum_temp_sum"]),
            "runtime_seconds": float(r["runtime_seconds"]),
        }
        for r in existing
    ]
    rows.append(
        {
            "run_type": args.run_type,
            "executors": args.executors,
            "row_count": row_count,
            "checksum_temp_sum": checksum,
            "runtime_seconds": runtime_sec,
        }
    )

    _write_csv(
        args.output_csv,
        ["run_type", "executors", "row_count", "checksum_temp_sum", "runtime_seconds"],
        rows,
    )

    print(
        f"\n[Fault-Tolerance] run_type={args.run_type} executors={args.executors} "
        f"rows={row_count} checksum={checksum} runtime={runtime_sec}s"
    )


def main() -> None:
    args = parse_args()
    spark = SparkSession.builder.appName(f"noaa-benchmark-{args.mode}").getOrCreate()
    try:
        if args.mode == "storage":
            run_storage_mode(spark, args)
        elif args.mode == "partitioning":
            run_partitioning_mode(spark, args)
        elif args.mode == "scale_out":
            run_scale_out_mode(spark, args)
        elif args.mode == "data_scale":
            run_data_scale_mode(spark, args)
        elif args.mode == "fault_tolerance":
            run_fault_tolerance_mode(spark, args)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
