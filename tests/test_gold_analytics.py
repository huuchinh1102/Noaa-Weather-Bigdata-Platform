import datetime
import importlib.util
import sys
import unittest
import zipfile
from pathlib import Path

import yaml

HAS_PYSPARK = importlib.util.find_spec("pyspark") is not None
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "spark-jobs"))


class StaticContractAndBundleTests(unittest.TestCase):
    """Validate DDL specs, K8s manifests, Trino SQL queries, and Superset ZIP bundle."""

    def test_ddl_specs_match_interface_contract(self):
        from common.ddl import (
            EXP_PARTITION_SPECS,
            GOLD_TABLE_SPECS,
            SILVER_OBSERVATIONS_SPEC,
            SILVER_STATIONS_SPEC,
        )

        self.assertEqual(len(SILVER_STATIONS_SPEC.column_names), 13)
        self.assertEqual(len(SILVER_OBSERVATIONS_SPEC.column_names), 26)
        self.assertEqual(SILVER_OBSERVATIONS_SPEC.partition_by, "obs_year, obs_month")

        expected_gold_counts = {
            "station_monthly_stats": (17, "obs_year"),
            "seasonal_regional_stats": (10, None),
            "station_climatology_baseline": (10, None),
            "station_anomalies": (12, "obs_year"),
            "extreme_events_summary": (9, "obs_year"),
        }
        self.assertEqual(set(GOLD_TABLE_SPECS.keys()), set(expected_gold_counts.keys()))
        for name, (col_count, part_by) in expected_gold_counts.items():
            spec = GOLD_TABLE_SPECS[name]
            self.assertEqual(len(spec.column_names), col_count, f"Column count mismatch for {name}")
            self.assertEqual(spec.partition_by, part_by, f"Partition mismatch for {name}")

        self.assertEqual(
            set(EXP_PARTITION_SPECS.keys()),
            {"obs_part_ym", "obs_part_ym_region", "obs_part_ym_spatial", "obs_overpartitioned"},
        )

    def test_k8s_trino_and_superset_manifests_are_valid(self):
        trino_docs = list(
            yaml.safe_load_all((ROOT / "k8s/trino/01-trino.yaml").read_text(encoding="utf-8"))
        )
        superset_docs = list(
            yaml.safe_load_all((ROOT / "k8s/superset/01-superset.yaml").read_text(encoding="utf-8"))
        )

        self.assertEqual(len(trino_docs), 4)
        for doc in trino_docs + superset_docs:
            self.assertEqual(doc["metadata"]["namespace"], "noaa-platform")

        trino_cm = trino_docs[0]["data"]["iceberg.properties"]
        self.assertIn("iceberg.catalog.type=rest", trino_cm)
        self.assertIn("http://iceberg-rest.noaa-platform.svc.cluster.local:8181", trino_cm)
        self.assertIn("fs.native-s3.enabled=true", trino_cm)

        trino_svc = trino_docs[3]
        self.assertEqual(trino_svc["spec"]["ports"][0]["port"], 8080)
        self.assertEqual(trino_svc["spec"]["ports"][0]["nodePort"], 30080)

        superset_svc = superset_docs[3]
        self.assertEqual(superset_svc["spec"]["ports"][0]["port"], 8088)
        self.assertEqual(superset_svc["spec"]["ports"][0]["nodePort"], 30088)

    def test_trino_sql_queries_follow_trino_dialect_and_contract(self):
        sql_dir = ROOT / "serving-analytics/trino_queries"
        expected_files = [
            "01_station_coverage.sql",
            "02_seasonal_regional_stats.sql",
            "03_extreme_events.sql",
            "04_station_anomalies.sql",
            "05_spatio_temporal_map.sql",
            "06_partition_explain_analyze.sql",
        ]
        for fname in expected_files:
            path = sql_dir / fname
            self.assertTrue(path.exists(), f"Missing SQL file: {fname}")
            text = path.read_text(encoding="utf-8")
            self.assertNotIn("percentile_approx", text, f"Use Trino approx_percentile in {fname}")
            self.assertIn(";", text)
            # Check balanced parentheses ignoring SQL comments
            active_sql = "\n".join(
                line.split("--")[0] for line in text.splitlines()
            )
            self.assertEqual(
                active_sql.count("("),
                active_sql.count(")"),
                f"Unbalanced parentheses in {fname}",
            )

    def test_superset_dashboard_zip_bundle_integrity(self):
        zip_path = ROOT / "serving-analytics/dashboard_exports/noaa_global_weather_dashboard.zip"
        self.assertTrue(zip_path.exists(), "Superset dashboard ZIP archive does not exist")

        with zipfile.ZipFile(zip_path, "r") as zf:
            names = zf.namelist()
            self.assertIn("noaa_global_weather_dashboard/metadata.yaml", names)
            meta = yaml.safe_load(zf.read("noaa_global_weather_dashboard/metadata.yaml"))
            self.assertEqual(meta["version"], "1.0.0")
            self.assertEqual(meta["type"], "Dashboard")

            db = yaml.safe_load(
                zf.read("noaa_global_weather_dashboard/databases/NOAA_Trino_Iceberg.yaml")
            )
            self.assertEqual(
                db["sqlalchemy_uri"],
                "trino://superset@trino.noaa-platform.svc.cluster.local:8080/iceberg",
            )

            dash = yaml.safe_load(
                zf.read("noaa_global_weather_dashboard/dashboards/NOAA_Global_Weather_Platform.yaml")
            )
            chart_uuids_in_dash = {
                node["meta"]["uuid"]
                for node in dash["position"].values()
                if isinstance(node, dict) and node.get("type") == "CHART"
            }
            self.assertEqual(len(chart_uuids_in_dash), 5)

            chart_files = [n for n in names if "/charts/" in n and n.endswith(".yaml")]
            self.assertEqual(len(chart_files), 5)
            viz_types = set()
            loaded_chart_uuids = set()
            for cf in chart_files:
                c_doc = yaml.safe_load(zf.read(cf))
                viz_types.add(c_doc["viz_type"])
                loaded_chart_uuids.add(c_doc["uuid"])

            self.assertIn("deck_scatter", viz_types)
            self.assertEqual(chart_uuids_in_dash, loaded_chart_uuids)


@unittest.skipUnless(HAS_PYSPARK, "PySpark is not installed")
class GoldAnalyticsPySparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import os
        from pyspark.sql import SparkSession

        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("noaa-gold-analytics-tests")
            .config("spark.ui.enabled", "false")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "4")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_geohash_and_macro_region_helpers(self):
        from pyspark.sql import functions as F
        from common.spatial_utils import encode_geohash, geohash_4, region_for

        self.assertEqual(encode_geohash(21.0285, 105.8542, 4), "w7er")
        self.assertIsNone(encode_geohash(None, 105.85))

        sample = self.spark.createDataFrame(
            [
                ("VM", 21.0285, 105.8542),   # FIPS Vietnam -> AS
                ("US", 40.7128, -74.0060),   # FIPS USA -> NA
                ("AY", -77.8500, 166.6667),  # FIPS Antarctica -> AN
                ("ZZ", 48.8566, 2.3522),     # Unknown FIPS, Paris coords -> EU fallback
                ("ZZ", 0.0, -178.0),         # Mid-Pacific mobile/buoy -> OTHER fallback
            ],
            ["country_code", "latitude", "longitude"],
        )
        out = (
            sample.withColumn("gh4", geohash_4(F.col("latitude"), F.col("longitude")))
            .withColumn("region", region_for("country_code", "latitude", "longitude"))
            .collect()
        )
        self.assertEqual(out[0]["gh4"], "w7er")
        self.assertEqual([r["region"] for r in out], ["AS", "NA", "AN", "EU", "OTHER"])

    def test_controlled_precip_zscore_anomalies_and_extremes(self):
        from pyspark.sql import types as T
        from analytics.seasonal_anomalies import (
            build_synthetic_silver_df,
            compute_all_gold_tables,
        )
        from common.ddl import GOLD_TABLE_SPECS

        schema = T.StructType(
            [
                T.StructField("station_id", T.StringType()),
                T.StructField("observation_ts", T.TimestampType()),
                T.StructField("obs_date", T.DateType()),
                T.StructField("obs_year", T.IntegerType()),
                T.StructField("obs_month", T.IntegerType()),
                T.StructField("obs_season", T.StringType()),
                T.StructField("report_type", T.StringType()),
                T.StructField("latitude", T.DoubleType()),
                T.StructField("longitude", T.DoubleType()),
                T.StructField("elevation_m", T.DoubleType()),
                T.StructField("country_code", T.StringType()),
                T.StructField("region", T.StringType()),
                T.StructField("geohash_4", T.StringType()),
                T.StructField("temperature_c", T.DoubleType()),
                T.StructField("dew_point_c", T.DoubleType()),
                T.StructField("wind_dir_deg", T.IntegerType()),
                T.StructField("wind_speed_ms", T.DoubleType()),
                T.StructField("sea_level_pressure_hpa", T.DoubleType()),
                T.StructField("precip_period_hours", T.IntegerType()),
                T.StructField("precip_depth_mm", T.DoubleType()),
                T.StructField("precip_rate_mm_hr", T.DoubleType()),
                T.StructField("temp_qc", T.StringType()),
                T.StructField("dew_qc", T.StringType()),
                T.StructField("wind_qc", T.StringType()),
                T.StructField("slp_qc", T.StringType()),
                T.StructField("precip_qc", T.StringType()),
            ]
        )

        rows = []

        def make_row(
            station_id,
            year,
            month,
            day,
            hour,
            temp_c,
            wind_ms=4.0,
            p_hours=1,
            p_depth=1.0,
            region="AS",
            gh="w7er",
        ):
            p_rate = (p_depth / p_hours) if (p_hours and p_depth is not None) else None
            return (
                station_id,
                datetime.datetime(year, month, day, hour, 0, 0),
                datetime.date(year, month, day),
                year,
                month,
                "JJA",
                "FM-15",
                21.03,
                105.85,
                12.0,
                "VM",
                region,
                gh,
                float(temp_c) if temp_c is not None else None,
                18.0,
                180,
                float(wind_ms) if wind_ms is not None else None,
                1010.0,
                p_hours,
                float(p_depth) if p_depth is not None else None,
                float(p_rate) if p_rate is not None else None,
                "1",
                "1",
                "1",
                "1",
                "1",
            )

        # Station S1: 6 years (2019..2024) in July.
        # Normal years 2019..2023 (~25-26C), extreme heatwave in 2024 (38.0C -> Z > 2.0 & heat_extreme >= 35C).
        normal_temps = {2019: 25.0, 2020: 25.4, 2021: 24.8, 2022: 25.2, 2023: 25.6, 2024: 38.0}
        for yr, t_val in normal_temps.items():
            # Two 1-hour precip rows (2.0 mm + 3.0 mm = 5.0 mm) + one 6-hour synoptic summary (5.0 mm)
            # Controlled precip must NOT double-count the 6-hour row because 1h count is 2/3 >= 50%!
            rows.append(make_row("48820099999", yr, 7, 1, 1, t_val, wind_ms=5.0, p_hours=1, p_depth=2.0))
            rows.append(make_row("48820099999", yr, 7, 1, 2, t_val, wind_ms=19.5, p_hours=1, p_depth=3.0))
            rows.append(make_row("48820099999", yr, 7, 1, 6, t_val, wind_ms=5.0, p_hours=6, p_depth=5.0))

        # Station S2: Only 3 years (2022..2024) -> baseline_years_count = 3 < 5 -> is_anomaly MUST be False
        for yr, t_val in {2022: 20.0, 2023: 20.5, 2024: 35.0}.items():
            # Synoptic-only 6h rainfall: rate = 3.0 / 6 = 0.5 mm/hr across 2 active days -> 0.5 * 24 * 2 = 24.0 mm
            rows.append(make_row("48899999999", yr, 7, 1, 6, t_val, p_hours=6, p_depth=3.0))
            rows.append(make_row("48899999999", yr, 7, 2, 6, t_val, p_hours=6, p_depth=3.0))

        silver_df = self.spark.createDataFrame(rows, schema=schema)
        gold_dfs = compute_all_gold_tables(silver_df, min_baseline_years=5)

        for name, spec in GOLD_TABLE_SPECS.items():
            self.assertEqual(gold_dfs[name].columns, spec.column_names)

        # Verify controlled monthly precipitation
        m_s1_2024 = (
            gold_dfs["station_monthly_stats"]
            .filter("station_id = '48820099999' AND obs_year = 2024 AND obs_month = 7")
            .collect()[0]
        )
        self.assertAlmostEqual(m_s1_2024["total_precip_mm"], 5.0, places=4)

        m_s2_2024 = (
            gold_dfs["station_monthly_stats"]
            .filter("station_id = '48899999999' AND obs_year = 2024 AND obs_month = 7")
            .collect()[0]
        )
        self.assertAlmostEqual(m_s2_2024["total_precip_mm"], 24.0, places=4)

        # Verify Z-score anomaly detection & baseline_years_count >= 5 noise filter
        anom_s1_2024 = (
            gold_dfs["station_anomalies"]
            .filter("station_id = '48820099999' AND obs_year = 2024 AND obs_month = 7")
            .collect()[0]
        )
        self.assertTrue(anom_s1_2024["is_anomaly"])
        self.assertGreaterEqual(anom_s1_2024["temp_z_score"], 2.0)

        anom_s2_2024 = (
            gold_dfs["station_anomalies"]
            .filter("station_id = '48899999999' AND obs_year = 2024 AND obs_month = 7")
            .collect()[0]
        )
        self.assertFalse(anom_s2_2024["is_anomaly"])

        # Verify extreme events summary (2024 has 3 rows at 38C for S1 + 2 rows at 35C for S2 = 5 heat extremes, and 1 gale wind 19.5 m/s)
        ext_2024 = (
            gold_dfs["extreme_events_summary"]
            .filter("obs_year = 2024 AND obs_month = 7")
            .collect()[0]
        )
        self.assertEqual(ext_2024["heat_extreme_count"], 5)
        self.assertEqual(ext_2024["high_wind_count"], 1)

        # Verify synthetic multi-year smoke test generator runs cleanly end-to-end
        synth_df = build_synthetic_silver_df(self.spark, 1200)
        synth_gold = compute_all_gold_tables(synth_df, min_baseline_years=5)
        self.assertGreater(
            synth_gold["station_anomalies"].filter("is_anomaly = true").count(),
            0,
        )


if __name__ == "__main__":
    unittest.main()
