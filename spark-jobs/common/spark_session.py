"""Create the contract-compliant Spark 3.5 / Iceberg / MinIO session."""

from __future__ import annotations

import os

from pyspark.sql import SparkSession


def build_spark(app_name: str) -> SparkSession:
    endpoint = os.environ.get(
        "S3_ENDPOINT", "http://minio.noaa-platform.svc.cluster.local:9000"
    )
    catalog_uri = os.environ.get(
        "ICEBERG_REST_URI",
        "http://iceberg-rest.noaa-platform.svc.cluster.local:8181",
    )
    builder = (
        SparkSession.builder.appName(app_name)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.iceberg.type", "rest")
        .config("spark.sql.catalog.iceberg.uri", catalog_uri)
        .config("spark.sql.catalog.iceberg.warehouse", "s3://warehouse/")
        .config("spark.sql.catalog.iceberg.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.iceberg.s3.endpoint", endpoint)
        .config("spark.sql.catalog.iceberg.s3.path-style-access", "true")
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.adaptive.enabled", "true")
    )
    access_key = os.environ.get("AWS_ACCESS_KEY_ID")
    secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY")
    if access_key:
        builder = (
            builder.config("spark.hadoop.fs.s3a.access.key", access_key)
            .config("spark.sql.catalog.iceberg.s3.access-key-id", access_key)
        )
    if secret_key:
        builder = (
            builder.config("spark.hadoop.fs.s3a.secret.key", secret_key)
            .config("spark.sql.catalog.iceberg.s3.secret-access-key", secret_key)
        )
    return builder.getOrCreate()
