"""Contract-locked Iceberg DDL definitions and schema helpers for Silver, Gold, and Exp layers.

All table names, column names, types, and partition specifications strictly follow
docs/INTERFACE_CONTRACT.md (Section 4.1, 4.2, and 4.3).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple

from pyspark.sql import SparkSession


@dataclass(frozen=True)
class IcebergTableSpec:
    """Immutable specification of a contract-locked Iceberg table."""

    short_name: str
    columns: Tuple[Tuple[str, str], ...]
    partition_by: Optional[str] = None

    @property
    def column_names(self) -> List[str]:
        return [col_name for col_name, _ in self.columns]

    def columns_ddl(self) -> str:
        return ",\n    ".join(f"{name} {dtype}" for name, dtype in self.columns)

    def create_table_sql(
        self,
        namespace: str,
        if_not_exists: bool = True,
    ) -> str:
        exists_clause = "IF NOT EXISTS " if if_not_exists else ""
        full_name = f"{namespace}.{self.short_name}"
        part_clause = f"\nPARTITIONED BY ({self.partition_by})" if self.partition_by else ""
        return (
            f"CREATE TABLE {exists_clause}{full_name} (\n"
            f"    {self.columns_ddl()}\n"
            f")\n"
            f"USING iceberg{part_clause}\n"
            f"TBLPROPERTIES (\n"
            f"    'format-version' = '2',\n"
            f"    'write.format.default' = 'parquet',\n"
            f"    'write.parquet.compression-codec' = 'snappy'\n"
            f")"
        )


SILVER_STATIONS_SPEC = IcebergTableSpec(
    short_name="stations",
    columns=(
        ("station_id", "STRING"),
        ("usaf", "STRING"),
        ("wban", "STRING"),
        ("station_name", "STRING"),
        ("country_code", "STRING"),
        ("state", "STRING"),
        ("region", "STRING"),
        ("latitude", "DOUBLE"),
        ("longitude", "DOUBLE"),
        ("elevation_m", "DOUBLE"),
        ("geohash_4", "STRING"),
        ("begin_date", "DATE"),
        ("end_date", "DATE"),
    ),
    partition_by=None,
)

SILVER_OBSERVATIONS_SPEC = IcebergTableSpec(
    short_name="weather_observations",
    columns=(
        ("station_id", "STRING"),
        ("observation_ts", "TIMESTAMP"),
        ("obs_date", "DATE"),
        ("obs_year", "INT"),
        ("obs_month", "INT"),
        ("obs_season", "STRING"),
        ("report_type", "STRING"),
        ("latitude", "DOUBLE"),
        ("longitude", "DOUBLE"),
        ("elevation_m", "DOUBLE"),
        ("country_code", "STRING"),
        ("region", "STRING"),
        ("geohash_4", "STRING"),
        ("temperature_c", "DOUBLE"),
        ("dew_point_c", "DOUBLE"),
        ("wind_dir_deg", "INT"),
        ("wind_speed_ms", "DOUBLE"),
        ("sea_level_pressure_hpa", "DOUBLE"),
        ("precip_period_hours", "INT"),
        ("precip_depth_mm", "DOUBLE"),
        ("precip_rate_mm_hr", "DOUBLE"),
        ("temp_qc", "STRING"),
        ("dew_qc", "STRING"),
        ("wind_qc", "STRING"),
        ("slp_qc", "STRING"),
        ("precip_qc", "STRING"),
    ),
    partition_by="obs_year, obs_month",
)

GOLD_STATION_MONTHLY_STATS_SPEC = IcebergTableSpec(
    short_name="station_monthly_stats",
    columns=(
        ("station_id", "STRING"),
        ("obs_year", "INT"),
        ("obs_month", "INT"),
        ("obs_season", "STRING"),
        ("region", "STRING"),
        ("country_code", "STRING"),
        ("latitude", "DOUBLE"),
        ("longitude", "DOUBLE"),
        ("geohash_4", "STRING"),
        ("obs_count", "BIGINT"),
        ("avg_temp_c", "DOUBLE"),
        ("min_temp_c", "DOUBLE"),
        ("max_temp_c", "DOUBLE"),
        ("avg_wind_ms", "DOUBLE"),
        ("max_wind_ms", "DOUBLE"),
        ("total_precip_mm", "DOUBLE"),
        ("avg_slp_hpa", "DOUBLE"),
    ),
    partition_by="obs_year",
)

GOLD_SEASONAL_REGIONAL_STATS_SPEC = IcebergTableSpec(
    short_name="seasonal_regional_stats",
    columns=(
        ("obs_year", "INT"),
        ("obs_season", "STRING"),
        ("region", "STRING"),
        ("active_stations", "BIGINT"),
        ("obs_count", "BIGINT"),
        ("avg_temp_c", "DOUBLE"),
        ("p05_temp_c", "DOUBLE"),
        ("p95_temp_c", "DOUBLE"),
        ("avg_precip_rate_mm_hr", "DOUBLE"),
        ("avg_wind_ms", "DOUBLE"),
    ),
    partition_by=None,
)

GOLD_STATION_CLIMATOLOGY_BASELINE_SPEC = IcebergTableSpec(
    short_name="station_climatology_baseline",
    columns=(
        ("station_id", "STRING"),
        ("obs_month", "INT"),
        ("baseline_years_count", "INT"),
        ("baseline_obs_count", "BIGINT"),
        ("mean_temp_c", "DOUBLE"),
        ("stddev_temp_c", "DOUBLE"),
        ("p05_temp_c", "DOUBLE"),
        ("p95_temp_c", "DOUBLE"),
        ("mean_precip_mm", "DOUBLE"),
        ("p95_wind_ms", "DOUBLE"),
    ),
    partition_by=None,
)

GOLD_STATION_ANOMALIES_SPEC = IcebergTableSpec(
    short_name="station_anomalies",
    columns=(
        ("station_id", "STRING"),
        ("obs_year", "INT"),
        ("obs_month", "INT"),
        ("region", "STRING"),
        ("latitude", "DOUBLE"),
        ("longitude", "DOUBLE"),
        ("geohash_4", "STRING"),
        ("avg_temp_c", "DOUBLE"),
        ("baseline_mean_temp_c", "DOUBLE"),
        ("temp_delta_c", "DOUBLE"),
        ("temp_z_score", "DOUBLE"),
        ("is_anomaly", "BOOLEAN"),
    ),
    partition_by="obs_year",
)

GOLD_EXTREME_EVENTS_SUMMARY_SPEC = IcebergTableSpec(
    short_name="extreme_events_summary",
    columns=(
        ("obs_year", "INT"),
        ("obs_month", "INT"),
        ("obs_season", "STRING"),
        ("region", "STRING"),
        ("geohash_4", "STRING"),
        ("heat_extreme_count", "BIGINT"),
        ("cold_extreme_count", "BIGINT"),
        ("high_wind_count", "BIGINT"),
        ("heavy_precip_count", "BIGINT"),
    ),
    partition_by="obs_year",
)

SILVER_TABLE_SPECS: Dict[str, IcebergTableSpec] = {
    spec.short_name: spec
    for spec in (SILVER_STATIONS_SPEC, SILVER_OBSERVATIONS_SPEC)
}

GOLD_TABLE_SPECS: Dict[str, IcebergTableSpec] = {
    spec.short_name: spec
    for spec in (
        GOLD_STATION_MONTHLY_STATS_SPEC,
        GOLD_SEASONAL_REGIONAL_STATS_SPEC,
        GOLD_STATION_CLIMATOLOGY_BASELINE_SPEC,
        GOLD_STATION_ANOMALIES_SPEC,
        GOLD_EXTREME_EVENTS_SUMMARY_SPEC,
    )
}

EXP_PARTITION_SPECS: Dict[str, IcebergTableSpec] = {
    "obs_part_ym": IcebergTableSpec(
        short_name="obs_part_ym",
        columns=SILVER_OBSERVATIONS_SPEC.columns,
        partition_by="obs_year, obs_month",
    ),
    "obs_part_ym_region": IcebergTableSpec(
        short_name="obs_part_ym_region",
        columns=SILVER_OBSERVATIONS_SPEC.columns,
        partition_by="obs_year, obs_month, region",
    ),
    "obs_part_ym_spatial": IcebergTableSpec(
        short_name="obs_part_ym_spatial",
        columns=SILVER_OBSERVATIONS_SPEC.columns,
        partition_by="obs_year, obs_month, truncate(2, geohash_4)",
    ),
    "obs_overpartitioned": IcebergTableSpec(
        short_name="obs_overpartitioned",
        columns=SILVER_OBSERVATIONS_SPEC.columns,
        partition_by="obs_year, obs_month, obs_date, country_code",
    ),
}


def ensure_namespace(spark: SparkSession, namespace: str) -> None:
    """Create the Iceberg namespace if it does not already exist."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")


def ensure_silver_tables(
    spark: SparkSession,
    namespace: str = "iceberg.silver",
    recreate: bool = False,
) -> None:
    """Create Silver Iceberg tables matching INTERFACE_CONTRACT.md Section 4.1."""
    ensure_namespace(spark, namespace)
    for spec in SILVER_TABLE_SPECS.values():
        if recreate:
            spark.sql(f"DROP TABLE IF EXISTS {namespace}.{spec.short_name}")
        spark.sql(spec.create_table_sql(namespace, if_not_exists=not recreate))


def ensure_gold_tables(
    spark: SparkSession,
    namespace: str = "iceberg.gold",
    recreate: bool = False,
) -> None:
    """Create all 5 Gold Iceberg tables matching INTERFACE_CONTRACT.md Section 4.2."""
    ensure_namespace(spark, namespace)
    for spec in GOLD_TABLE_SPECS.values():
        if recreate:
            spark.sql(f"DROP TABLE IF EXISTS {namespace}.{spec.short_name}")
        spark.sql(spec.create_table_sql(namespace, if_not_exists=not recreate))
