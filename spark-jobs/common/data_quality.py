"""Aggregate and render the mandatory NOAA data-quality report."""

from __future__ import annotations

import csv
from pathlib import Path

from pyspark.sql import DataFrame, functions as F

FIELDS = {
    "tmp": "temperature_c",
    "dew": "dew_point_c",
    "wind": "wind_speed_ms",
    "slp": "sea_level_pressure_hpa",
    "precip": "precip_depth_mm",
}


def _count_true(name: str):
    return F.sum(F.when(F.coalesce(F.col(name), F.lit(False)), 1).otherwise(0)).cast("long")


def quality_summary(audit: DataFrame) -> DataFrame:
    expressions = [
        F.count("*").cast("long").alias("raw_row_count"),
        _count_true("_drop_invalid_key").alias("dropped_invalid_key"),
        _count_true("_drop_report_type").alias("dropped_report_type"),
        _count_true("_drop_duplicate").alias("dropped_duplicate"),
        _count_true("_drop_station").alias("dropped_unmatched_station"),
        _count_true("_drop_empty").alias("dropped_empty_measurements"),
        _count_true("_silver_valid").alias("silver_row_count"),
    ]
    for prefix, final_column in FIELDS.items():
        expressions.extend([
            F.round(F.avg(F.coalesce(F.col(f"_{prefix}_sentinel"), F.lit(False)).cast("double")) * 100, 4).alias(f"{prefix}_missing_sentinel_pct"),
            F.round(F.avg(F.coalesce(F.col(f"_{prefix}_bad_qc"), F.lit(False)).cast("double")) * 100, 4).alias(f"{prefix}_bad_qc_pct"),
            F.round(F.avg((F.coalesce(F.col(f"_{prefix}_bounds"), F.lit(False)) & ~F.coalesce(F.col(f"_{prefix}_sentinel"), F.lit(False))).cast("double")) * 100, 4).alias(f"{prefix}_out_of_bounds_pct"),
            F.round(F.avg((F.col(final_column).isNotNull() & F.col("_silver_valid")).cast("double")) * 100, 4).alias(f"{prefix}_valid_pct"),
        ])
    per_year = audit.withColumn("scope", F.coalesce(F.col("obs_year").cast("string"), F.lit("UNKNOWN"))).groupBy("scope").agg(*expressions)
    total = audit.withColumn("scope", F.lit("TOTAL")).groupBy("scope").agg(*expressions)
    return per_year.unionByName(total).orderBy(F.when(F.col("scope") == "TOTAL", 1).otherwise(0), "scope")


def write_quality_report(summary: DataFrame, csv_path: str, markdown_path: str) -> None:
    """Collect the small yearly summary and write stable single-file artifacts."""
    rows = [row.asDict(recursive=True) for row in summary.collect()]
    if not rows:
        raise RuntimeError("Data-quality summary is empty")
    csv_file, md_file = Path(csv_path), Path(markdown_path)
    csv_file.parent.mkdir(parents=True, exist_ok=True)
    md_file.parent.mkdir(parents=True, exist_ok=True)
    columns = list(rows[0])
    with csv_file.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)

    total = next(row for row in rows if row["scope"] == "TOTAL")
    field_table = []
    for prefix in FIELDS:
        field_table.append(
            f"| {prefix.upper()} | {total[prefix + '_missing_sentinel_pct']:.4f} | "
            f"{total[prefix + '_bad_qc_pct']:.4f} | {total[prefix + '_out_of_bounds_pct']:.4f} | "
            f"{total[prefix + '_valid_pct']:.4f} |"
        )
    md_file.write_text(
        "# Data Quality Report\n\n"
        "> Generated automatically by `spark-jobs/etl/raw_to_iceberg.py`. "
        "All percentages use the raw rows in their scope as denominator.\n\n"
        "## Tổng quan\n\n"
        f"- Raw rows: **{total['raw_row_count']:,}**\n"
        f"- Silver rows: **{total['silver_row_count']:,}**\n"
        f"- Dropped report types (`SOD`/`SOM`): **{total['dropped_report_type']:,}**\n"
        f"- Dropped duplicates: **{total['dropped_duplicate']:,}**\n"
        f"- Dropped unmatched stations: **{total['dropped_unmatched_station']:,}**\n"
        f"- Dropped empty measurements: **{total['dropped_empty_measurements']:,}**\n\n"
        "## Chất lượng theo trường (toàn bộ dữ liệu)\n\n"
        "| Field | Sentinel % | Bad QC % | Out-of-bounds % | Valid % |\n"
        "|---|---:|---:|---:|---:|\n" + "\n".join(field_table) + "\n\n"
        "Chi tiết theo từng năm nằm trong `experiment_results/data_quality_summary.csv`. "
        "Các phép đo lỗi được gán `NULL`; dòng chỉ bị loại khi không khớp trạm hoặc cả năm phép đo chính đều rỗng.\n",
        encoding="utf-8",
    )
