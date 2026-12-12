#!/usr/bin/env python3
"""Copy the ORIGINAL NOAA per-station CSV objects byte-for-byte into MinIO.

The consolidated ``noaa/csv/year=YYYY/*.csv.gz`` parts only keep 8 canonical
columns. This job preserves the untouched source objects listed in each
``noaa/archives/year=YYYY-manifest.json`` so the raw layer is a true,
immutable copy of what NOAA published.

Layout: s3://raw/noaa/original/year=YYYY/<station>.csv  (+ _SUCCESS marker)
Re-running is idempotent (objects with identical size are skipped).
"""

from __future__ import annotations

import argparse
import json
import logging
import os
from concurrent.futures import ThreadPoolExecutor, as_completed

import boto3
from botocore import UNSIGNED
from botocore.config import Config

SOURCE_BUCKET = "noaa-global-hourly-pds"
LOG = logging.getLogger("archive-originals")


def build_clients(endpoint: str, workers: int):
    cfg = Config(max_pool_connections=max(workers * 2, 10), retries={"max_attempts": 8, "mode": "adaptive"})
    dest = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY"),
        region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        config=cfg,
    )
    src = boto3.client(
        "s3",
        region_name="us-east-1",
        config=Config(
            signature_version=UNSIGNED,
            max_pool_connections=max(workers * 2, 10),
            retries={"max_attempts": 8, "mode": "adaptive"},
        ),
    )
    return src, dest


def dest_key(year: int, source_key: str) -> str:
    name = source_key.split("/", 1)[1] if "/" in source_key else source_key
    return f"noaa/original/year={year}/{name}"


def copy_one(src, dest, bucket: str, year: int, item: dict) -> int:
    key = dest_key(year, item["key"])
    try:
        head = dest.head_object(Bucket=bucket, Key=key)
        if head["ContentLength"] == item["size"]:
            return 0
    except dest.exceptions.ClientError:
        pass
    body = src.get_object(Bucket=SOURCE_BUCKET, Key=item["key"])["Body"]
    try:
        data = body.read()
    finally:
        body.close()
    if len(data) != item["size"]:
        raise IOError(f"Size mismatch for {item['key']}: {len(data)} != {item['size']}")
    dest.put_object(Bucket=bucket, Key=key, Body=data, ContentType="text/csv")
    return len(data)


def process_year(src, dest, bucket: str, year: int, workers: int, dry_run: bool) -> tuple[int, int]:
    manifest_key = f"noaa/archives/year={year}-manifest.json"
    manifest = json.loads(dest.get_object(Bucket=bucket, Key=manifest_key)["Body"].read())
    objects = manifest["objects"]
    total = sum(o["size"] for o in objects)
    LOG.info("Year %s: %s objects, %.2f GB in manifest", year, len(objects), total / 1024**3)
    if dry_run:
        return len(objects), total

    marker = f"noaa/original/year={year}/_SUCCESS"
    try:
        dest.head_object(Bucket=bucket, Key=marker)
        LOG.info("Year %s already archived; skipping", year)
        return len(objects), total
    except dest.exceptions.ClientError:
        pass

    done = copied = 0
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(copy_one, src, dest, bucket, year, o) for o in objects]
        for fut in as_completed(futures):
            copied += fut.result()
            done += 1
            if done % 500 == 0:
                LOG.info("Year %s: %s/%s objects, %.2f GB copied", year, done, len(objects), copied / 1024**3)
    dest.put_object(Bucket=bucket, Key=marker, Body=b"")
    LOG.info("Year %s archived: %s objects (%.2f GB newly copied)", year, len(objects), copied / 1024**3)
    return len(objects), total


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--years", nargs="+", type=int, required=True)
    parser.add_argument("--bucket", default="raw")
    parser.add_argument(
        "--s3-endpoint",
        default=os.environ.get("S3_ENDPOINT", "http://minio.noaa-platform.svc.cluster.local:9000"),
    )
    parser.add_argument("--workers", type=int, default=16)
    parser.add_argument("--dry-run", action="store_true", help="Only sum manifest sizes")
    args = parser.parse_args()

    src, dest = build_clients(args.s3_endpoint, args.workers)
    grand_objects = grand_bytes = 0
    for year in args.years:
        n, b = process_year(src, dest, args.bucket, year, args.workers, args.dry_run)
        grand_objects += n
        grand_bytes += b
    LOG.info("TOTAL: %s objects, %.2f GB", grand_objects, grand_bytes / 1024**3)


if __name__ == "__main__":
    main()
