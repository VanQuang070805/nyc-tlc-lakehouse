"""Upload source files directly into immutable MinIO Bronze.

Each source file is uploaded to Bronze, then verified by size and SHA-256.
Silver is deliberately a separate downstream step, so a failed transformation
can always be replayed from Bronze.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import logging
import mimetypes
import os
import re
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from dotenv import load_dotenv


# File is stored at <repo>/ingestion/python/ingest_landing.py.
# The repository root is therefore two levels above the script directory.
PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_SOURCE_DIR = PROJECT_ROOT / "data" / "source"
DEFAULT_MANIFEST = PROJECT_ROOT / "data" / "metadata" / "ingestion_manifest.csv"
MONTH_PATTERN = re.compile(
    r"^(?P<service>yellow)_tripdata_(?P<year>20\d{2})-"
    r"(?P<month>0[1-9]|1[0-2])\.parquet$",
    re.IGNORECASE,
)
MANIFEST_FIELDS = [
    "pipeline_run_id",
    "ingestion_ts_utc",
    "source_month",
    "source_file",
    "source_path",
    "target_bucket",
    "bronze_key",
    "target_key",
    "bronze_status",
    "source_type",
    "size_bytes",
    "row_count",
    "source_sha256",
    "status",
    "error",
]
CHUNK_SIZE_BYTES = 1024 * 1024
LOGGER = logging.getLogger("nyc_tlc.ingestion")


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def configure_logging() -> None:
    """Configure concise console logging without writing secrets to a log file."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)sZ %(levelname)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )


def env_value(*names: str, default: str | None = None) -> str | None:
    for name in names:
        value = os.getenv(name)
        if value:
            return value
    return default


def normalize_endpoint(value: str, port: str = "9000") -> str:
    value = value.strip().rstrip("/")
    if "://" not in value:
        if value.rsplit(":", 1)[-1].isdigit():
            return f"http://{value}"
        return f"http://{value}:{port}"
    return value


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(CHUNK_SIZE_BYTES), b""):
            digest.update(chunk)
    return digest.hexdigest()


def row_count(path: Path, source_type: str) -> int | None:
    if source_type == "parquet":
        try:
            import pyarrow.parquet as pq

            return pq.ParquetFile(path).metadata.num_rows
        except Exception:
            return None
    try:
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            return max(sum(1 for _ in handle) - 1, 0)
    except (OSError, UnicodeError):
        return None


def discover_sources(source_dir: Path, year: str) -> list[tuple[str, Path, str]]:
    """Return the expected 12 Yellow monthly files and one zone lookup."""
    if not source_dir.is_dir():
        raise FileNotFoundError(f"Source directory does not exist: {source_dir}")

    missing: list[str] = []
    files: list[tuple[str, Path, str]] = []
    for month in range(1, 13):
        name = f"yellow_tripdata_{year}-{month:02d}.parquet"
        path = source_dir / name
        if not path.is_file():
            missing.append(name)
        else:
            files.append((f"{year}-{month:02d}", path, "parquet"))
    if missing:
        raise FileNotFoundError("Missing expected source files: " + ", ".join(missing))

    lookup_candidates = sorted(
        path
        for path in source_dir.iterdir()
        if path.is_file() and re.fullmatch(r"taxi[_-]zone.*\.csv", path.name, re.IGNORECASE)
    )
    if not lookup_candidates:
        raise FileNotFoundError("No taxi zone lookup CSV found (expected taxi_zone_lookup.csv or taxi_zone.csv)")
    if len(lookup_candidates) > 1:
        names = ", ".join(path.name for path in lookup_candidates)
        raise RuntimeError(f"More than one taxi zone lookup CSV found; keep exactly one: {names}")
    files.append(("lookup", lookup_candidates[0], "reference"))
    return files


def make_s3_client() -> Any:
    endpoint = normalize_endpoint(
        env_value("MINIO_ENDPOINT_HOST", default="localhost") or "localhost",
        env_value("MINIO_API_PORT", default="9000") or "9000",
    )
    access_key = env_value("MINIO_ACCESS_KEY", "MINIO_ROOT_USER")
    secret_key = env_value("MINIO_SECRET_KEY", "MINIO_ROOT_PASSWORD")
    if not access_key or not secret_key:
        raise RuntimeError(
            "MinIO credentials are missing. Set MINIO_ROOT_USER/MINIO_ROOT_PASSWORD "
            "or MINIO_ACCESS_KEY/MINIO_SECRET_KEY in .env."
        )
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name=env_value("MINIO_REGION", default="us-east-1"),
        config=Config(
            connect_timeout=10,
            read_timeout=120,
            retries={"mode": "standard", "max_attempts": 5},
            max_pool_connections=4,
        ),
    )


def ensure_bucket(s3: Any, bucket: str) -> None:
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError as exc:
        status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if status == 403:
            raise RuntimeError(f"No permission to access MinIO bucket: {bucket}") from exc
        code = str(exc.response.get("Error", {}).get("Code", ""))
        if status in (404, 301) or code in {"404", "NoSuchBucket", "NotFound"}:
            s3.create_bucket(Bucket=bucket)
            LOGGER.info("Created bucket s3://%s", bucket)
            return
        raise


def existing_object(s3: Any, bucket: str, key: str) -> dict[str, Any] | None:
    try:
        return s3.head_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if status == 404:
            return None
        code = exc.response.get("Error", {}).get("Code")
        if code in ("404", "NoSuchKey", "NotFound"):
            return None
        raise


def verify_uploaded_object(
    s3: Any,
    bucket: str,
    key: str,
    expected_size: int,
    expected_checksum: str,
) -> None:
    """Fail the file if MinIO does not expose the expected object metadata."""
    remote = existing_object(s3, bucket, key)
    if remote is None:
        raise RuntimeError(f"Upload verification failed: object does not exist: s3://{bucket}/{key}")
    metadata = {str(k).lower(): str(v) for k, v in remote.get("Metadata", {}).items()}
    actual_size = int(remote.get("ContentLength", -1))
    actual_checksum = metadata.get("sha256")
    if actual_size != expected_size or actual_checksum != expected_checksum:
        raise RuntimeError(
            "Upload verification failed for "
            f"s3://{bucket}/{key}: size={actual_size}/{expected_size}, "
            f"sha256={actual_checksum}/{expected_checksum}"
        )


def write_manifest(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        "w", encoding="utf-8", newline="", delete=False, dir=path.parent, prefix=f".{path.name}."
    ) as handle:
        writer = csv.DictWriter(handle, fieldnames=MANIFEST_FIELDS)
        writer.writeheader()
        writer.writerows(rows)
        temporary = Path(handle.name)
    temporary.replace(path)


def process_file(
    s3: Any,
    bucket: str,
    bronze_prefix: str,
    source_month: str,
    path: Path,
    source_type: str,
    run_id: str,
    ingestion_ts: str,
    dry_run: bool,
    force: bool,
) -> dict[str, Any]:
    bronze_key = f"{bronze_prefix.strip('/')}/{path.name}"
    checksum = sha256_file(path)
    size = path.stat().st_size
    record: dict[str, Any] = {
        "pipeline_run_id": run_id,
        "ingestion_ts_utc": ingestion_ts,
        "source_month": source_month,
        "source_file": path.name,
        "source_path": str(path),
        "target_bucket": bucket,
        "bronze_key": bronze_key,
        "target_key": bronze_key,
        "bronze_status": "planned" if dry_run else "pending",
        "source_type": source_type,
        "size_bytes": size,
        "row_count": row_count(path, source_type),
        "source_sha256": checksum,
        "status": "planned" if dry_run else "pending",
        "error": "",
    }
    if dry_run:
        return record

    try:
        content_type = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
        metadata = {
            "sha256": checksum,
            "source-month": source_month,
            "source-file": path.name,
            "pipeline-run-id": run_id,
        }

        # Upload directly to immutable Bronze. A checksum match makes the run
        # idempotent. A different payload under the same business filename is
        # rejected: immutable raw evidence must never be overwritten.
        bronze_remote = existing_object(s3, bucket, bronze_key)
        bronze_metadata = {
            str(k).lower(): str(v)
            for k, v in (bronze_remote or {}).get("Metadata", {}).items()
        }
        bronze_same = (
            bronze_remote
            and bronze_metadata.get("sha256") == checksum
            and bronze_remote.get("ContentLength") == size
        )
        if bronze_same:
            record["bronze_status"] = "skipped_existing"
        elif bronze_remote:
            raise RuntimeError(
                "Immutable Bronze collision for "
                f"s3://{bucket}/{bronze_key}. The object already exists with a "
                "different checksum. Ingest the corrected source under a new "
                "versioned filename; --force never overwrites Bronze."
            )
        else:
            s3.upload_file(
                str(path),
                Bucket=bucket,
                Key=bronze_key,
                ExtraArgs={"ContentType": content_type, "Metadata": metadata},
            )
            verify_uploaded_object(s3, bucket, bronze_key, size, checksum)
            record["bronze_status"] = "uploaded"

        if record["bronze_status"] == "skipped_existing":
            record["status"] = "skipped_existing"
        else:
            record["status"] = "uploaded"
    except Exception as exc:  # one file failure must be visible and retryable
        record["status"] = "failed"
        record["error"] = f"{type(exc).__name__}: {exc}"
        LOGGER.error("%s failed: %s", path.name, record["error"])
    return record


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Upload 12 Yellow NYC TLC files directly into immutable MinIO Bronze"
    )
    parser.add_argument("--source-dir", default=str(env_value("SOURCE_DIR", default=str(DEFAULT_SOURCE_DIR))))
    parser.add_argument("--bucket", default=env_value("MINIO_BUCKET", default="lakehouse"))
    parser.add_argument(
        "--bronze-prefix",
        "--prefix",
        dest="bronze_prefix",
        default=env_value("BRONZE_PREFIX", default="bronze/nyc_tlc"),
        help="Immutable Bronze prefix; --prefix is retained as a compatibility alias",
    )
    parser.add_argument("--year", default=None, help="Four-digit source year; defaults to DATA_YEAR or 2024")
    parser.add_argument("--manifest-path", default=env_value("INGESTION_MANIFEST_PATH", default=str(DEFAULT_MANIFEST)))
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--dry-run", action="store_true", help="Validate and write manifest without uploading")
    parser.add_argument(
        "--force",
        action="store_true",
        help="Deprecated compatibility flag; immutable Bronze is never overwritten",
    )
    return parser.parse_args()


def main() -> int:
    configure_logging()
    load_dotenv(PROJECT_ROOT / ".env")
    args = parse_args()
    source_dir = Path(args.source_dir).expanduser().resolve()
    manifest_path = Path(args.manifest_path).expanduser()
    if not manifest_path.is_absolute():
        manifest_path = PROJECT_ROOT / manifest_path
    year = str(args.year or env_value("DATA_YEAR", default="2024") or "2024")
    if not re.fullmatch(r"20\d{2}", year):
        raise SystemExit(f"Invalid --year/DATA_YEAR value: {year!r}")

    run_id = args.run_id or f"ingest-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid4().hex[:8]}"
    ingestion_ts = utc_now()
    sources = discover_sources(source_dir, year)
    LOGGER.info("Discovered %d source files in %s", len(sources), source_dir)
    s3 = None if args.dry_run else make_s3_client()
    if s3 is not None:
        ensure_bucket(s3, args.bucket)

    rows: list[dict[str, Any]] = []
    for source_month, path, source_type in sources:
        record = process_file(
            s3=s3,
            bucket=args.bucket,
            bronze_prefix=args.bronze_prefix,
            source_month=source_month,
            path=path,
            source_type=source_type,
            run_id=run_id,
            ingestion_ts=ingestion_ts,
            dry_run=args.dry_run,
            force=args.force,
        )
        rows.append(record)
        print(
            f"{record['status'].upper():18} {path.name} -> "
            f"bronze={record['bronze_key']}"
        )

    write_manifest(manifest_path, rows)
    counts: dict[str, int] = {}
    for row in rows:
        counts[row["status"]] = counts.get(row["status"], 0) + 1
    print(f"RUN_ID={run_id}")
    print(f"MANIFEST={manifest_path}")
    print("SUMMARY=" + ", ".join(f"{key}:{value}" for key, value in sorted(counts.items())))
    if any(row["status"] == "failed" for row in rows):
        return 1
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (FileNotFoundError, RuntimeError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        raise SystemExit(1)
