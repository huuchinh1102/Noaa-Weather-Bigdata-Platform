"""Contract-locked station and weather transformations with audit columns."""

from __future__ import annotations

from pyspark.sql import DataFrame, Window, functions as F, types as T

from common.spatial_utils import geohash_4, region_for

VALID_QC = ["0", "1", "4", "5", "9", "C", "I", "M", "P", "R", "U"]
BAD_QC = ["2", "3", "6", "7", "A"]

WEATHER_COLUMNS = [
    "station_id", "observation_ts", "obs_date", "obs_year", "obs_month",
    "obs_season", "report_type", "latitude", "longitude", "elevation_m",
    "country_code", "region", "geohash_4", "temperature_c", "dew_point_c",
    "wind_dir_deg", "wind_speed_ms", "sea_level_pressure_hpa",
    "precip_period_hours", "precip_depth_mm", "precip_rate_mm_hr",
    "temp_qc", "dew_qc", "wind_qc", "slp_qc", "precip_qc",
]


def read_stations(spark, path: str) -> DataFrame:
    schema = T.StructType([
        T.StructField("USAF", T.StringType()), T.StructField("WBAN", T.StringType()),
        T.StructField("STATION NAME", T.StringType()), T.StructField("CTRY", T.StringType()),
        T.StructField("STATE", T.StringType()), T.StructField("ICAO", T.StringType()),
        T.StructField("LAT", T.StringType()), T.StructField("LON", T.StringType()),
        T.StructField("ELEV(M)", T.StringType()), T.StructField("BEGIN", T.StringType()),
        T.StructField("END", T.StringType()),
    ])
    raw = spark.read.option("header", True).schema(schema).csv(path)
    usaf = F.lpad(F.trim(F.col("USAF")), 6, "0")
    wban = F.lpad(F.trim(F.col("WBAN")), 5, "0")
    latitude, longitude = F.col("LAT").cast("double"), F.col("LON").cast("double")
    return (
        raw.select(
            F.concat(usaf, wban).alias("station_id"), usaf.alias("usaf"), wban.alias("wban"),
            F.trim(F.col("STATION NAME")).alias("station_name"),
            F.upper(F.trim(F.col("CTRY"))).alias("country_code"),
            F.trim(F.col("STATE")).alias("state"), latitude.alias("latitude"),
            longitude.alias("longitude"), F.col("ELEV(M)").cast("double").alias("elevation_m"),
            F.to_date("BEGIN", "yyyyMMdd").alias("begin_date"),
            F.to_date("END", "yyyyMMdd").alias("end_date"),
        )
        .filter(latitude.between(-90.0, 90.0) & longitude.between(-180.0, 180.0))
        .filter(~((latitude == 0.0) & (longitude == 0.0)))
        .withColumn("region", region_for("country_code", "latitude", "longitude"))
        .withColumn("geohash_4", geohash_4("latitude", "longitude"))
        .select(
            "station_id", "usaf", "wban", "station_name", "country_code", "state",
            "region", "latitude", "longitude", "elevation_m", "geohash_4",
            "begin_date", "end_date",
        )
        .dropDuplicates(["station_id"])
    )


def _part(name: str, index: int) -> F.Column:
    return F.trim(F.split(F.coalesce(F.col(name), F.lit("")), ",").getItem(index))


def _valid_measure(raw: F.Column, qc: F.Column, low: float, high: float, divisor=10.0):
    value = raw.cast("double") / F.lit(divisor)
    return F.when(qc.isin(VALID_QC) & value.between(low, high), value.cast("double"))


def transform_weather(raw: DataFrame, stations: DataFrame, start_year: int, end_year: int):
    """Return ``(silver_rows, audit_rows)`` from raw NOAA CSV rows."""
    base = (
        raw.withColumn("_row_id", F.monotonically_increasing_id())
        .withColumn("station_id", F.lpad(F.trim(F.col("STATION").cast("string")), 11, "0"))
        .withColumn("observation_ts", F.to_timestamp("DATE"))
        .withColumn("obs_year", F.year("observation_ts"))
        .withColumn("report_type", F.upper(F.trim("REPORT_TYPE")))
        .withColumn("_tmp_raw", _part("TMP", 0)).withColumn("temp_qc", F.upper(_part("TMP", 1)))
        .withColumn("_dew_raw", _part("DEW", 0)).withColumn("dew_qc", F.upper(_part("DEW", 1)))
        .withColumn("_wind_dir_raw", _part("WND", 0)).withColumn("_wind_dir_qc", F.upper(_part("WND", 1)))
        .withColumn("_wind_type", F.upper(_part("WND", 2)))
        .withColumn("_wind_speed_raw", _part("WND", 3)).withColumn("wind_qc", F.upper(_part("WND", 4)))
        .withColumn("_slp_raw", _part("SLP", 0)).withColumn("slp_qc", F.upper(_part("SLP", 1)))
        .withColumn("_precip_period_raw", _part("AA1", 0)).withColumn("_precip_raw", _part("AA1", 1))
        .withColumn("precip_qc", F.upper(_part("AA1", 3)))
    )
    base = (
        base.withColumn(
            "_drop_invalid_key",
            F.col("station_id").isNull()
            | (F.col("station_id") == "")
            | F.col("observation_ts").isNull()
            | F.col("obs_year").isNull()
            | ~F.col("obs_year").between(start_year, end_year),
        )
        .withColumn("_drop_report_type", F.col("report_type").isin("SOD", "SOM"))
    )
    eligible = base.filter(~F.col("_drop_invalid_key") & ~F.col("_drop_report_type"))
    score = sum(F.when(F.col(c).isNotNull() & (F.trim(F.col(c)) != ""), 1).otherwise(0) for c in ["TMP", "DEW", "WND", "SLP", "AA1"])
    preferred = sum(F.when(F.col(c).isin("1", "5"), 1).otherwise(0) for c in ["temp_qc", "dew_qc", "wind_qc", "slp_qc", "precip_qc"])
    rank_window = Window.partitionBy("station_id", "observation_ts").orderBy(score.desc(), preferred.desc(), F.col("_row_id"))
    eligible = eligible.withColumn("_dedupe_rank", F.row_number().over(rank_window)).withColumn("_drop_duplicate", F.col("_dedupe_rank") > 1)
    rejected_early = base.filter(F.col("_drop_invalid_key") | F.col("_drop_report_type")).withColumn("_drop_duplicate", F.lit(False))
    staged = rejected_early.unionByName(eligible, allowMissingColumns=True)

    staged = (
        staged.withColumn("_tmp_sentinel", F.col("_tmp_raw").isin("+9999", "9999", "-9999"))
        .withColumn("_dew_sentinel", F.col("_dew_raw").isin("+9999", "9999", "-9999"))
        .withColumn("_wind_sentinel", F.col("_wind_speed_raw") == "9999")
        .withColumn("_slp_sentinel", F.col("_slp_raw") == "99999")
        .withColumn("_precip_sentinel", (F.col("_precip_raw") == "9999") | (F.col("_precip_period_raw").cast("int") <= 0) | (F.col("_precip_period_raw") == "99"))
        .withColumn("_tmp_bad_qc", ~F.coalesce(F.col("temp_qc").isin(VALID_QC), F.lit(False)))
        .withColumn("_dew_bad_qc", ~F.coalesce(F.col("dew_qc").isin(VALID_QC), F.lit(False)))
        .withColumn("_wind_bad_qc", ~F.coalesce(F.col("wind_qc").isin(VALID_QC), F.lit(False)))
        .withColumn("_slp_bad_qc", ~F.coalesce(F.col("slp_qc").isin(VALID_QC), F.lit(False)))
        .withColumn("_precip_bad_qc", ~F.coalesce(F.col("precip_qc").isin(VALID_QC), F.lit(False)))
        .withColumn("_tmp_bounds", ~((F.col("_tmp_raw").cast("double") / 10.0).between(-95.0, 65.0)))
        .withColumn("_dew_bounds", ~((F.col("_dew_raw").cast("double") / 10.0).between(-100.0, 45.0)))
        .withColumn("_wind_bounds", ~((F.col("_wind_speed_raw").cast("double") / 10.0).between(0.0, 120.0)))
        .withColumn("_slp_bounds", ~((F.col("_slp_raw").cast("double") / 10.0).between(850.0, 1100.0)))
        .withColumn("_precip_bounds", ~((F.col("_precip_raw").cast("double") / 10.0).between(0.0, 1000.0)) | ~F.col("_precip_period_raw").cast("int").between(1, 72))
        .withColumn("temperature_c", _valid_measure(F.col("_tmp_raw"), F.col("temp_qc"), -95.0, 65.0))
        .withColumn("dew_point_c", _valid_measure(F.col("_dew_raw"), F.col("dew_qc"), -100.0, 45.0))
        .withColumn("wind_speed_ms", _valid_measure(F.col("_wind_speed_raw"), F.col("wind_qc"), 0.0, 120.0))
        .withColumn("sea_level_pressure_hpa", _valid_measure(F.col("_slp_raw"), F.col("slp_qc"), 850.0, 1100.0))
        .withColumn("precip_period_hours", F.when(~F.col("_precip_sentinel") & F.col("_precip_period_raw").cast("int").between(1, 72), F.col("_precip_period_raw").cast("int")))
        .withColumn("precip_depth_mm", F.when(F.col("precip_qc").isin(VALID_QC) & ~F.col("_precip_sentinel") & ~F.col("_precip_bounds"), F.col("_precip_raw").cast("double") / 10.0))
    )
    staged = staged.withColumn(
        "_dew_bounds",
        F.coalesce(F.col("_dew_bounds"), F.lit(False))
        | (F.col("dew_point_c").isNotNull() & F.col("temperature_c").isNotNull() & (F.col("dew_point_c") > F.col("temperature_c") + 0.5)),
    ).withColumn("dew_point_c", F.when(F.col("dew_point_c") <= F.col("temperature_c") + 0.5, F.col("dew_point_c")).when(F.col("temperature_c").isNull(), F.col("dew_point_c")))
    wind_dir = F.col("_wind_dir_raw").cast("int")
    staged = staged.withColumn("wind_dir_deg", F.when(F.col("_wind_dir_qc").isin(VALID_QC) & wind_dir.between(0, 360) & ~((F.col("_wind_type").isin("V", "C")) & (wind_dir == 999)), wind_dir))
    station_dim = stations.select("station_id", "latitude", "longitude", "elevation_m", "country_code", "region", "geohash_4").withColumn("_station_match", F.lit(True))
    staged = staged.join(F.broadcast(station_dim), "station_id", "left").withColumn("_drop_station", F.col("_station_match").isNull())
    staged = staged.withColumn("_drop_empty", F.col("temperature_c").isNull() & F.col("dew_point_c").isNull() & F.col("wind_speed_ms").isNull() & F.col("sea_level_pressure_hpa").isNull() & F.col("precip_depth_mm").isNull())
    staged = (
        staged.withColumn("obs_date", F.to_date("observation_ts"))
        .withColumn("obs_month", F.month("observation_ts"))
        .withColumn("obs_season", F.when(F.col("obs_month").isin(12, 1, 2), "DJF").when(F.col("obs_month").isin(3, 4, 5), "MAM").when(F.col("obs_month").isin(6, 7, 8), "JJA").otherwise("SON"))
        .withColumn("precip_rate_mm_hr", F.when(F.col("precip_period_hours") > 0, F.col("precip_depth_mm") / F.col("precip_period_hours")))
    )
    drop_any = F.col("_drop_invalid_key") | F.col("_drop_report_type") | F.col("_drop_duplicate") | F.col("_drop_station") | F.col("_drop_empty")
    staged = staged.withColumn("_silver_valid", ~drop_any)
    return staged.filter("_silver_valid").select(*WEATHER_COLUMNS), staged
