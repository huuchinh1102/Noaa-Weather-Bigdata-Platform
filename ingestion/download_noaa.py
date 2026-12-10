#!/usr/bin/env python3
"""Download NOAA Global Hourly data and publish consolidated CSV.GZ files.

NOAA now publishes one CSV object per station in the public NODD S3 bucket.
This job records an immutable source manifest, normalizes the varying station
headers, and streams the rows into larger gzip files for Spark. Re-running the
command is idempotent unless ``--force`` is supplied.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import io
import json
import logging
import os
import shutil
import tarfile
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, BinaryIO, Iterable

NOAA_BASE_URL = "https://www.ncei.noaa.gov/data/global-hourly/archive/csv"
SOURCE_BUCKET = "noaa-global-hourly-pds"
METADATA_BUCKET = "noaa-isd-pds"
METADATA_KEY = "isd-history.csv"
CANONICAL_COLUMNS = ["STATION", "DATE", "REPORT_TYPE", "TMP", "DEW", "WND", "SLP", "AA1"]
LOG = logging.getLogger("noaa-ingestion")


def _copy_response(url: str, destination: Path) -> None:
    """Download *url* atomically to *destination*."""
    import requests

    partial = destination.with_suffix(destination.suffix + ".part")
    with requests.get(url, stream=True, timeout=(15, 300)) as response:
        response.raise_for_status()
        with partial.open("wb") as output:
            for chunk in response.iter_content(1024 * 1024):
                if chunk:
                    output.write(chunk)
    partial.replace(destination)


def _object_exists(s3: Any, bucket: str, key: str) -> bool:
    try:
        s3.head_object(Bucket=bucket, Key=key)
        return True
    except s3.exceptions.ClientError as exc:
        status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if status == 404:
            return False
        raise


def _upload(s3: Any, source: Path, bucket: str, key: str) -> None:
    from boto3.s3.transfer import TransferConfig

    LOG.info("Uploading s3://%s/%s", bucket, key)
    s3.upload_file(
        str(source),
        bucket,
        key,
        Config=TransferConfig(multipart_threshold=64 * 1024**2, max_concurrency=4),
    )


def _csv_members(archive: tarfile.TarFile) -> Iterable[tarfile.TarInfo]:
    """Yield regular CSV members without extracting paths to disk."""
    for member in archive:
        if member.isfile() and member.name.lower().endswith((".csv", ".csv.gz")):
            yield member


def _open_member(archive: tarfile.TarFile, member: tarfile.TarInfo) -> BinaryIO:
    raw = archive.extractfile(member)
    if raw is None:
        raise OSError(f"Unable to read archive member {member.name}")
    return gzip.GzipFile(fileobj=raw) if member.name.lower().endswith(".gz") else raw


def consolidate_archive(
    archive_path: Path, output_dir: Path, year: int, target_size_mb: int
) -> list[Path]:
    """Consolidate archive members, retaining exactly one CSV header per part.

    Parts rotate on the gzip stream's compressed byte position. This keeps
    memory bounded and targets the contract's 64--128 MB final object size.
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    target_bytes = target_size_mb * 1024**2
    outputs: list[Path] = []
    output = None
    canonical_header: bytes | None = None

    def start_part() -> gzip.GzipFile:
        path = output_dir / f"part-{year}-{len(outputs):05d}.csv.gz"
        outputs.append(path)
        stream = gzip.open(path, "wb", compresslevel=6)
        if canonical_header:
            stream.write(canonical_header)
        return stream

    with tarfile.open(archive_path, mode="r:gz") as archive:
        try:
            for member in _csv_members(archive):
                with _open_member(archive, member) as source:
                    header = source.readline()
                    if not header:
                        continue
                    if not header.endswith(b"\n"):
                        header += b"\n"
                    if canonical_header is None:
                        canonical_header = header
                    elif header.strip() != canonical_header.strip():
                        raise ValueError(f"CSV header mismatch in {member.name}")
                    if output is None:
                        output = start_part()
                    for line in iter(source.readline, b""):
                        # Gzip writes in blocks; fileobj.tell() advances whenever
                        # a compressed block is emitted and avoids costly flushes.
                        if output.fileobj.tell() >= target_bytes:
                            output.close()
                            output = start_part()
                        output.write(line)
        finally:
            if output is not None:
                output.close()
    return outputs


def build_s3_client(args: argparse.Namespace) -> Any:
    import boto3

    return boto3.client(
        "s3",
        endpoint_url=args.s3_endpoint,
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY"),
        region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
    )


def build_source_client() -> Any:
    import boto3
    from botocore import UNSIGNED
    from botocore.config import Config

    return boto3.client(
        "s3",
        region_name="us-east-1",
        config=Config(signature_version=UNSIGNED, retries={"max_attempts": 8, "mode": "adaptive"}),
    )


def list_source_objects(source: Any, year: int, max_source_gb: float | None) -> list[dict]:
    limit = int(max_source_gb * 1024**3) if max_source_gb else None
    selected: list[dict] = []
    selected_bytes = 0
    paginator = source.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=SOURCE_BUCKET, Prefix=f"{year}/"):
        for item in page.get("Contents", []):
            if not item["Key"].lower().endswith(".csv"):
                continue
            if limit is not None and selected and selected_bytes + item["Size"] > limit:
                return selected
            selected.append({"key": item["Key"], "size": item["Size"], "etag": item["ETag"].strip('"')})
            selected_bytes += item["Size"]
    return selected


def _download_source_object(source: Any, item: dict) -> tuple[dict, bytes]:
    body = source.get_object(Bucket=SOURCE_BUCKET, Key=item["key"])["Body"]
    try:
        return item, body.read()
    finally:
        body.close()


def iter_source_payloads(source: Any, objects: list[dict], workers: int):
    """Download with bounded concurrency while preserving deterministic order."""
    with ThreadPoolExecutor(max_workers=workers) as pool:
        pending = {}
        next_submit = 0
        window = max(workers * 2, 1)
        while next_submit < min(window, len(objects)):
            pending[next_submit] = pool.submit(_download_source_object, source, objects[next_submit])
            next_submit += 1
        for index in range(len(objects)):
            yield pending.pop(index).result()
            if next_submit < len(objects):
                pending[next_submit] = pool.submit(_download_source_object, source, objects[next_submit])
                next_submit += 1


def consolidate_nodd_objects(
    source: Any,
    objects: list[dict],
    output_dir: Path,
    year: int,
    target_size_mb: int,
    workers: int,
) -> tuple[list[Path], int]:
    """Normalize variable NOAA headers and create contract-sized gzip parts."""
    output_dir.mkdir(parents=True, exist_ok=True)
    target_bytes = target_size_mb * 1024**2
    outputs: list[Path] = []
    output = None
    writer = None
    row_count = 0

    def start_part():
        path = output_dir / f"part-{year}-{len(outputs):05d}.csv.gz"
        outputs.append(path)
        stream = gzip.open(path, "wt", encoding="utf-8", newline="", compresslevel=6)
        csv_writer = csv.DictWriter(stream, fieldnames=CANONICAL_COLUMNS, extrasaction="ignore")
        csv_writer.writeheader()
        return stream, csv_writer

    try:
        for item, payload in iter_source_payloads(source, objects, workers):
            reader = csv.DictReader(io.StringIO(payload.decode("utf-8-sig")))
            if not reader.fieldnames or not {"STATION", "DATE"}.issubset(reader.fieldnames):
                raise ValueError(f"Missing required columns in {item['key']}")
            if output is None:
                output, writer = start_part()
            for row in reader:
                if output.buffer.fileobj.tell() >= target_bytes:
                    output.close()
                    output, writer = start_part()
                writer.writerow({name: row.get(name, "") or "" for name in CANONICAL_COLUMNS})
                row_count += 1
    finally:
        if output is not None:
            output.close()
    return outputs, row_count


def _clear_incomplete_parts(s3: Any, bucket: str, prefix: str) -> None:
    """Remove stale generated parts before publishing a fresh complete set."""
    paginator = s3.get_paginator("list_objects_v2")
    batch = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for item in page.get("Contents", []):
            key = item["Key"]
            if key.endswith(".csv.gz") or key.endswith("_SUCCESS"):
                batch.append({"Key": key})
                if len(batch) == 1000:
                    s3.delete_objects(Bucket=bucket, Delete={"Objects": batch})
                    batch = []
    if batch:
        s3.delete_objects(Bucket=bucket, Delete={"Objects": batch})


def ingest_year(s3: Any, args: argparse.Namespace, work_dir: Path, year: int) -> None:
    source = build_source_client()
    manifest_key = f"noaa/archives/year={year}-manifest.json"
    csv_prefix = f"noaa/csv/year={year}/"
    marker_key = csv_prefix + "_SUCCESS"
    if not args.force and _object_exists(s3, args.bucket, marker_key):
        LOG.info("Year %s already complete; skipping", year)
        return

    year_dir = work_dir / str(year)
    year_dir.mkdir(parents=True, exist_ok=True)
    objects = list_source_objects(source, year, args.max_source_gb)
    if not objects:
        raise RuntimeError(f"No NOAA CSV objects found for {year}")
    parts_dir = year_dir / "parts"
    parts, row_count = consolidate_nodd_objects(
        source, objects, parts_dir, year, args.target_size_mb, args.workers
    )
    if not parts:
        raise RuntimeError(f"No CSV rows found for {year}")
    manifest = year_dir / f"year={year}-manifest.json"
    manifest.write_text(
        json.dumps(
            {
                "source_bucket": SOURCE_BUCKET,
                "year": year,
                "source_bytes": sum(item["size"] for item in objects),
                "source_object_count": len(objects),
                "normalized_row_count": row_count,
                "objects": objects,
            },
            separators=(",", ":"),
        ),
        encoding="utf-8",
    )
    _upload(s3, manifest, args.bucket, manifest_key)
    _clear_incomplete_parts(s3, args.bucket, csv_prefix)
    for part in parts:
        _upload(s3, part, args.bucket, csv_prefix + part.name)
    s3.put_object(Bucket=args.bucket, Key=marker_key, Body=b"")
    LOG.info("Published %s consolidated files for %s", len(parts), year)
    if not args.keep_local:
        shutil.rmtree(year_dir)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--years", nargs="+", type=int, default=[2023])
    parser.add_argument("--bucket", default="raw")
    parser.add_argument(
        "--s3-endpoint",
        default=os.environ.get(
            "S3_ENDPOINT", "http://minio.noaa-platform.svc.cluster.local:9000"
        ),
    )
    parser.add_argument("--target-size-mb", type=int, default=96)
    parser.add_argument("--max-source-gb", type=float, help="Limit source bytes for a dev sample")
    parser.add_argument("--workers", type=int, default=16)
    parser.add_argument("--work-dir")
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--keep-local", action="store_true")
    args = parser.parse_args()
    if not all(1901 <= year <= 2100 for year in args.years):
        parser.error("years must be between 1901 and 2100")
    if not 64 <= args.target_size_mb <= 128:
        parser.error("target-size-mb must be in the contract range 64..128")
    if args.max_source_gb is not None and args.max_source_gb <= 0:
        parser.error("max-source-gb must be positive")
    if not 1 <= args.workers <= 64:
        parser.error("workers must be between 1 and 64")
    return args


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = parse_args()
    s3 = build_s3_client(args)
    if args.work_dir:
        root = Path(args.work_dir)
        root.mkdir(parents=True, exist_ok=True)
        temporary = None
    else:
        temporary = tempfile.TemporaryDirectory(prefix="noaa-")
        root = Path(temporary.name)

    source = build_source_client()
    metadata = root / METADATA_KEY
    metadata_key = "noaa/metadata/isd-history.csv"
    if args.force or not _object_exists(s3, args.bucket, metadata_key):
        source.download_file(METADATA_BUCKET, METADATA_KEY, str(metadata))
        _upload(s3, metadata, args.bucket, metadata_key)
    for year in sorted(set(args.years)):
        ingest_year(s3, args, root, year)
    if temporary:
        temporary.cleanup()


if __name__ == "__main__":
    main()
