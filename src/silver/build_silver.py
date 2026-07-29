"""Build canonical Silver Parquet and Apache Iceberg tables.

The command reads immutable Bronze objects from MinIO (or local source files
for a controlled smoke test), standardizes the NYC TLC schema, writes one
Parquet file per month for audit/serving, and writes the same Arrow tables to
an Iceberg table in MinIO with month-level idempotency.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import os
import shutil
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import boto3
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
from botocore.exceptions import ClientError
from dotenv import load_dotenv
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import assign_fresh_schema_ids
from pyiceberg.transforms import IdentityTransform

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from scripts.ingest_landing import discover_sources, env_value, normalize_endpoint, sha256_file


DEFAULT_OUTPUT = PROJECT_ROOT / "data" / "silver" / "latest"
MANIFEST_FIELDS = [
    "pipeline_run_id",
    "source_month",
    "source_file",
    "source_sha256",
    "source_rows",
    "silver_rows",
    "silver_path",
    "iceberg_table",
    "status",
    "error",
]

SOURCE_TO_SILVER = {
    "VendorID": "vendor_id",
    "tpep_pickup_datetime": "pickup_datetime",
    "tpep_dropoff_datetime": "dropoff_datetime",
    "passenger_count": "passenger_count",
    "trip_distance": "trip_distance",
    "RatecodeID": "rate_code_id",
    "store_and_fwd_flag": "store_and_forward_flag",
    "PULocationID": "pu_location_id",
    "DOLocationID": "do_location_id",
    "payment_type": "payment_type",
    "fare_amount": "fare_amount",
    "extra": "extra",
    "mta_tax": "mta_tax",
    "tip_amount": "tip_amount",
    "tolls_amount": "tolls_amount",
    "improvement_surcharge": "improvement_surcharge",
    "total_amount": "total_amount",
    "congestion_surcharge": "congestion_surcharge",
    "Airport_fee": "airport_fee",
}


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def s3_client() -> Any:
    endpoint = normalize_endpoint(
        env_value("MINIO_ENDPOINT_HOST", default="localhost") or "localhost",
        env_value("MINIO_API_PORT", default="9000") or "9000",
    )
    access = env_value("MINIO_ACCESS_KEY", "MINIO_ROOT_USER")
    secret = env_value("MINIO_SECRET_KEY", "MINIO_ROOT_PASSWORD")
    if not access or not secret:
        raise RuntimeError("MinIO credentials are missing in .env")
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access,
        aws_secret_access_key=secret,
        region_name=env_value("MINIO_REGION", default="us-east-1"),
    )


def object_checksum(s3: Any, bucket: str, key: str, local_path: Path) -> str:
    try:
        head = s3.head_object(Bucket=bucket, Key=key)
        metadata = {str(k).lower(): str(v) for k, v in head.get("Metadata", {}).items()}
        if metadata.get("sha256"):
            return metadata["sha256"]
    except ClientError:
        pass
    return sha256_file(local_path)


def canonicalize(raw: pa.Table, source_month: str, source_file: str, run_id: str, checksum: str) -> pa.Table:
    missing = [name for name in SOURCE_TO_SILVER if name not in raw.column_names]
    if missing:
        raise ValueError(f"Missing required source columns: {', '.join(missing)}")

    selected = raw.select(list(SOURCE_TO_SILVER))
    selected = selected.rename_columns(list(SOURCE_TO_SILVER.values()))
    row_count = selected.num_rows
    technical = pa.table(
        {
            "source_month": pa.array([source_month] * row_count, type=pa.string()),
            "source_file": pa.array([source_file] * row_count, type=pa.string()),
            "pipeline_run_id": pa.array([run_id] * row_count, type=pa.string()),
            "ingestion_ts": pa.array(
                [datetime.now(timezone.utc)] * row_count,
                type=pa.timestamp("us", tz="UTC"),
            ),
            "source_checksum": pa.array([checksum] * row_count, type=pa.string()),
        }
    )
    return pa.Table.from_arrays(
        [*technical.columns, *selected.columns],
        schema=pa.schema([*technical.schema, *selected.schema]),
    )


def download_bronze(s3: Any, bucket: str, prefix: str, name: str, target_dir: Path) -> tuple[Path, str]:
    key = f"{prefix.strip('/')}/{name}"
    target = target_dir / name
    s3.download_file(bucket, key, str(target))
    return target, object_checksum(s3, bucket, key, target)


def load_iceberg_catalog():
    catalog_uri = env_value(
        "ICEBERG_CATALOG_URI",
        default=f"sqlite:///{(PROJECT_ROOT / 'iceberg_catalog.db').as_posix()}",
    )
    warehouse = env_value("ICEBERG_WAREHOUSE", default="s3://lakehouse/iceberg")
    endpoint = normalize_endpoint(
        env_value("MINIO_ENDPOINT_HOST", default="localhost") or "localhost",
        env_value("MINIO_API_PORT", default="9000") or "9000",
    )
    access = env_value("MINIO_ACCESS_KEY", "MINIO_ROOT_USER")
    secret = env_value("MINIO_SECRET_KEY", "MINIO_ROOT_PASSWORD")
    return load_catalog(
        "default",
        type="sql",
        uri=catalog_uri,
        warehouse=warehouse,
        **{
            "s3.endpoint": endpoint,
            "s3.access-key-id": access or "",
            "s3.secret-access-key": secret or "",
            "s3.region": env_value("MINIO_REGION", default="us-east-1") or "us-east-1",
            "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
            "write.parquet.compression-codec": "zstd",
        },
    )


def get_or_create_table(catalog: Any, identifier: str, arrow_schema: pa.Schema, location: str):
    try:
        return catalog.load_table(identifier)
    except NoSuchTableError:
        namespace = identifier.split(".", 1)[0]
        try:
            catalog.create_namespace(namespace)
        except Exception:
            pass
        # Arrow schemas read from Parquet do not carry Iceberg field IDs.  The
        # catalog converter therefore gives them temporary -1 IDs.  Create a
        # real Iceberg schema first, then build the partition spec from the
        # real source field ID.  Passing an Arrow positional index here causes
        # PyIceberg to fail with "Could not find in old schema".
        iceberg_schema = assign_fresh_schema_ids(Catalog._convert_schema_if_needed(arrow_schema, 2))
        source_month_id = iceberg_schema.find_field("source_month").field_id
        partition_spec = PartitionSpec(
            PartitionField(
                source_id=source_month_id,
                field_id=1000,
                transform=IdentityTransform(),
                name="source_month",
            )
        )
        return catalog.create_table(
            identifier,
            schema=iceberg_schema,
            location=location,
            partition_spec=partition_spec,
        )


def write_manifest(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=MANIFEST_FIELDS)
        writer.writeheader()
        writer.writerows(rows)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build canonical Silver Parquet and Iceberg")
    parser.add_argument("--bucket", default=env_value("MINIO_BUCKET", default="lakehouse"))
    parser.add_argument("--bronze-prefix", default=env_value("BRONZE_PREFIX", default="bronze/nyc_tlc"))
    parser.add_argument("--source-dir", default=None, help="Local source for smoke tests; default reads MinIO Bronze")
    parser.add_argument("--year", default=env_value("DATA_YEAR", default="2024"))
    parser.add_argument("--output-dir", default=str(DEFAULT_OUTPUT))
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--skip-iceberg", action="store_true", help="Only write local Silver Parquet for a smoke test")
    return parser.parse_args()


def main() -> int:
    load_dotenv(PROJECT_ROOT / ".env")
    args = parse_args()
    run_id = args.run_id or f"silver-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    output_dir = Path(args.output_dir).expanduser().resolve()
    output_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = output_dir / "silver_manifest.csv"
    rows: list[dict[str, Any]] = []
    s3 = None if args.source_dir else s3_client()
    catalog = None if args.skip_iceberg else load_iceberg_catalog()
    trip_table = None

    with tempfile.TemporaryDirectory(prefix="nyc-tlc-silver-") as temp_name:
        temp_dir = Path(temp_name)
        if args.source_dir:
            sources = discover_sources(Path(args.source_dir).resolve(), str(args.year))
        else:
            sources = [
                (f"{args.year}-{month:02d}", Path(f"yellow_tripdata_{args.year}-{month:02d}.parquet"), "parquet")
                for month in range(1, 13)
            ]
            sources.append(("lookup", Path("taxi_zone_lookup.csv"), "reference"))

        lookup_source = next((path for month, path, source_type in sources if source_type == "reference"), None)
        if lookup_source is not None:
            if args.source_dir:
                lookup_local = lookup_source
            else:
                lookup_local, _ = download_bronze(
                    s3, args.bucket, args.bronze_prefix, lookup_source.name, temp_dir
                )
            shutil.copy2(lookup_local, output_dir / "taxi_zone_lookup.csv")

        for source_month, source_path, source_type in sources:
            if source_type != "parquet":
                continue
            if args.source_dir:
                local_path = source_path
                checksum = sha256_file(local_path)
            else:
                local_path, checksum = download_bronze(
                    s3, args.bucket, args.bronze_prefix, source_path.name, temp_dir
                )
            try:
                raw = pq.read_table(local_path)
                canonical = canonicalize(raw, source_month, local_path.name, run_id, checksum)
                output_path = output_dir / f"yellow_trips_{source_month}.parquet"
                pq.write_table(canonical, output_path, compression="zstd")
                identifier = "silver.yellow_trips"
                if not args.skip_iceberg:
                    if trip_table is None:
                        trip_table = get_or_create_table(
                            catalog,
                            identifier,
                            canonical.schema,
                            f"s3://{args.bucket}/iceberg/silver/yellow_trips",
                        )
                    snapshot_properties = {"pipeline_run_id": run_id, "source_month": source_month}
                    if trip_table.current_snapshot() is None:
                        trip_table.append(canonical, snapshot_properties=snapshot_properties)
                    else:
                        # Replace the month partition instead of blindly
                        # appending it. If a run is interrupted after January
                        # and retried, January is rewritten once rather than
                        # duplicated.
                        trip_table.dynamic_partition_overwrite(
                            canonical,
                            snapshot_properties=snapshot_properties,
                        )
                rows.append(
                    {
                        "pipeline_run_id": run_id,
                        "source_month": source_month,
                        "source_file": local_path.name,
                        "source_sha256": checksum,
                        "source_rows": raw.num_rows,
                        "silver_rows": canonical.num_rows,
                        "silver_path": str(output_path),
                        "iceberg_table": "silver.yellow_trips" if not args.skip_iceberg else "",
                        "status": "succeeded",
                        "error": "",
                    }
                )
                print(f"SILVER_OK {source_month} rows={canonical.num_rows}")
            except Exception as exc:
                rows.append(
                    {
                        "pipeline_run_id": run_id,
                        "source_month": source_month,
                        "source_file": local_path.name,
                        "source_sha256": checksum,
                        "source_rows": "",
                        "silver_rows": "",
                        "silver_path": "",
                        "iceberg_table": "",
                        "status": "failed",
                        "error": f"{type(exc).__name__}: {exc}",
                    }
                )
                print(f"SILVER_FAILED {source_month}: {exc}")

    write_manifest(manifest_path, rows)
    print(f"MANIFEST={manifest_path}")
    if len(rows) != 12 or any(row["status"] != "succeeded" for row in rows):
        return 1
    print(f"SILVER_GATE=PASS months={len(rows)} run_id={run_id}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
