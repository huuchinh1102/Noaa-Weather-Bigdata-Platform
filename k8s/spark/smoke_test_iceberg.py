"""Smoke test verifying Spark 3.5 on Kubernetes + Iceberg REST Catalog + MinIO."""

from pyspark.sql import SparkSession


def main() -> None:
    spark = SparkSession.builder.appName("iceberg-k8s-smoke-test").getOrCreate()
    try:
        for ns in ("silver", "gold", "exp"):
            spark.sql(f"CREATE NAMESPACE IF NOT EXISTS iceberg.{ns}")

        spark.sql("DROP TABLE IF EXISTS iceberg.silver._smoke_test")
        spark.sql(
            """
            CREATE TABLE iceberg.silver._smoke_test (
                id INT,
                station_id STRING,
                temperature_c DOUBLE
            ) USING iceberg
            """
        )
        spark.sql(
            """
            INSERT INTO iceberg.silver._smoke_test VALUES
                (1, '01001099999', 12.5),
                (2, '48820099999', 31.8),
                (3, '72202012839', 26.4)
            """
        )

        row_count = spark.sql("SELECT COUNT(*) AS cnt FROM iceberg.silver._smoke_test").collect()[0]["cnt"]
        assert row_count == 3, f"Expected 3 rows, got {row_count}"

        spark.sql("DROP TABLE IF EXISTS iceberg.silver._smoke_test")
        print("=== ICEBERG + MINIO + SPARK ON K8S SMOKE TEST PASSED ===")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
