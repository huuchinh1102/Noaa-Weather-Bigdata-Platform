import importlib.util
import sys
import tempfile
import unittest
from pathlib import Path


HAS_PYSPARK = importlib.util.find_spec("pyspark") is not None
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "spark-jobs"))


@unittest.skipUnless(HAS_PYSPARK, "PySpark is not installed")
class SparkTransformationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("noaa-transformation-tests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_filters_deduplicates_and_parses_measurements(self):
        from common.data_quality import quality_summary, write_quality_report
        from common.transformations import read_stations, transform_weather

        with tempfile.TemporaryDirectory() as directory:
            station_file = Path(directory) / "isd-history.csv"
            station_file.write_text(
                "USAF,WBAN,STATION NAME,CTRY,STATE,ICAO,LAT,LON,ELEV(M),BEGIN,END\n"
                "010010,99999,TEST STATION,NO,,,60.0,10.0,100.0,20000101,20241231\n",
                encoding="utf-8",
            )
            stations = read_stations(self.spark, str(station_file))
            raw = self.spark.createDataFrame(
                [
                    ("01001099999", "2023-01-01T00:00:00", "FM-15", "+0125,1", "+0081,1", "240,1,N,0051,1", "10132,1", "01,0005,0,1"),
                    ("01001099999", "2023-01-01T00:00:00", "FM-15", "+0125,1", None, None, None, None),
                    ("01001099999", "2023-01-02T00:00:00", "SOD", "+0100,1", "+0050,1", "240,1,N,0051,1", "10132,1", "01,0005,0,1"),
                    ("01001099999", "2023-01-03T00:00:00", "FM-15", "+0100,2", "+0050,2", "240,1,N,0051,2", "10132,2", "01,0005,0,2"),
                    ("99999999999", "2023-01-04T00:00:00", "FM-15", "+0100,1", "+0050,1", "240,1,N,0051,1", "10132,1", "01,0005,0,1"),
                ],
                ["STATION", "DATE", "REPORT_TYPE", "TMP", "DEW", "WND", "SLP", "AA1"],
            )

            silver, audit = transform_weather(raw, stations, 2005, 2024)
            rows = silver.collect()

            self.assertEqual(audit.count(), 5)
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0].station_id, "01001099999")
            self.assertAlmostEqual(rows[0].temperature_c, 12.5)
            self.assertAlmostEqual(rows[0].wind_speed_ms, 5.1)
            self.assertAlmostEqual(rows[0].precip_rate_mm_hr, 0.5)
            self.assertEqual(rows[0].obs_season, "DJF")
            self.assertEqual(rows[0].region, "EU")

            summary = quality_summary(audit)
            total = next(row for row in summary.collect() if row.scope == "TOTAL")
            self.assertEqual(total.raw_row_count, 5)
            self.assertEqual(total.silver_row_count, 1)
            self.assertEqual(total.dropped_report_type, 1)
            self.assertEqual(total.dropped_duplicate, 1)
            self.assertEqual(total.dropped_unmatched_station, 1)
            self.assertEqual(total.dropped_empty_measurements, 1)
            csv_path, md_path = Path(directory) / "dq.csv", Path(directory) / "dq.md"
            write_quality_report(summary, str(csv_path), str(md_path))
            self.assertIn("TOTAL", csv_path.read_text(encoding="utf-8"))
            self.assertIn("Raw rows: **5**", md_path.read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main()
