"""Delete explicitly selected MinIO layers before a clean rebuild.

Source files are always outside this script's scope. Bronze deletion requires
the separate --include-bronze flag because it removes immutable raw objects.
Use --confirm for the destructive operation; without it the script is a
read-only inventory.
"""

from __future__ import annotations

import argparse
import os
import shutil
import sys
from pathlib import Path

import boto3
import requests
from botocore.config import Config
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from processing.silver.build_silver import load_iceberg_catalog  # noqa: E402

SILVER_TABLES = ["tlc_trips", "taxi_zone"]
GOLD_TABLES = [
    "dim_date", "dim_payment", "dim_rate_code", "dim_vendor", "dim_zone",
    "fact_trip", "dim_dropoff_location", "dim_payment_type",
    "dim_pickup_location", "fct_daily_trips", "fct_trips", "stg_yellow_trips",
    "stg_taxi_zone", "snap_dim_rate_code",
    "snap_dim_vendor", "snap_dim_zone",
    "snap_dim_payment_type__dbt_tmp", "snap_dim_rate_code__dbt_tmp",
    "snap_dim_vendor__dbt_tmp", "snap_dim_zone__dbt_tmp",
]


def env(name: str, default: str = "") -> str:
    return os.getenv(name, default)


def s3_client():
    endpoint = env("MINIO_ENDPOINT_HOST", "localhost")
    port = env("MINIO_API_PORT", "9000")
    if not endpoint.startswith("http://") and not endpoint.startswith("https://"):
        endpoint = f"http://{endpoint}"
    if not endpoint.rsplit("/", 1)[-1].rsplit(":", 1)[-1].isdigit():
        endpoint = f"{endpoint}:{port}"
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=env("MINIO_ACCESS_KEY", env("MINIO_ROOT_USER")),
        aws_secret_access_key=env("MINIO_SECRET_KEY", env("MINIO_ROOT_PASSWORD")),
        region_name=env("MINIO_REGION", "us-east-1"),
        config=Config(signature_version="s3v4"),
    )


def clickhouse(query: str) -> None:
    response = requests.post(
        f"http://{env('CLICKHOUSE_HOST', 'localhost')}:{env('CLICKHOUSE_HTTP_PORT', '8123')}",
        params={"query": query},
        auth=(env("CLICKHOUSE_USER", "default"), env("CLICKHOUSE_PASSWORD", "")),
        timeout=60,
    )
    if response.status_code not in (200, 404):
        raise RuntimeError(f"ClickHouse cleanup failed: {response.status_code} {response.text[:500]}")


def layer_config(layer: str) -> tuple[list[str], list[str]]:
    if layer == "bronze":
        return [], ["bronze/nyc_tlc/", "iceberg/bronze/"]
    if layer == "silver":
        return SILVER_TABLES, ["iceberg/silver/"]
    return GOLD_TABLES, ["iceberg/gold/", "iceberg/gold_v2/", "iceberg/gold_ext/"]


def list_objects(s3, bucket: str, prefix: str) -> tuple[int, int]:
    count = 0
    size = 0
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for item in page.get("Contents", []):
            count += 1
            size += int(item.get("Size", 0))
    return count, size


def delete_prefix(s3, bucket: str, prefix: str) -> tuple[int, int]:
    deleted = 0
    size = 0
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        objects = page.get("Contents", [])
        if not objects:
            continue
        s3.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": x["Key"]} for x in objects]})
        deleted += len(objects)
        size += sum(int(x.get("Size", 0)) for x in objects)
    return deleted, size


def drop_catalog_tables(layer: str, identifiers: list[str]) -> None:
    catalog = load_iceberg_catalog()
    if layer == "bronze":
        try:
            identifiers = [str(item[1]) for item in catalog.list_tables("bronze")]
        except Exception:
            identifiers = []
    for name in identifiers:
        identifier = f"{layer}.{name}"
        try:
            catalog.drop_table(identifier)
            print(f"CATALOG_DROPPED {identifier}")
        except Exception:
            pass


def drop_clickhouse_objects(layer: str) -> None:
    if layer == "bronze":
        return
    database = "silver" if layer == "silver" else "gold"
    names = SILVER_TABLES if layer == "silver" else GOLD_TABLES
    for name in names:
        clickhouse(f"DROP TABLE IF EXISTS {database}.{name}")
        clickhouse(f"DROP VIEW IF EXISTS {database}.{name}")


def main() -> int:
    load_dotenv(PROJECT_ROOT / ".env")
    parser = argparse.ArgumentParser(description="Reset selected MinIO layers")
    parser.add_argument("--layer", choices=["bronze", "silver", "gold", "all"], default="all")
    parser.add_argument("--confirm", action="store_true")
    parser.add_argument(
        "--include-bronze",
        action="store_true",
        help="Explicitly include immutable Bronze objects in the reset",
    )
    parser.add_argument(
        "--minio-only",
        action="store_true",
        help="Delete the selected MinIO prefixes and Iceberg registrations without dropping ClickHouse objects",
    )
    parser.add_argument(
        "--delete-local-silver",
        action="store_true",
        help="Also remove only data/silver/latest; preserve catalog.db and source/Bronze data",
    )
    args = parser.parse_args()

    if args.layer == "bronze" and not args.include_bronze:
        raise SystemExit("Bronze reset requires --include-bronze")
    if args.layer == "all":
        layers = ["bronze", "silver", "gold"] if args.include_bronze else ["silver", "gold"]
    else:
        layers = [args.layer]
    s3 = s3_client()
    bucket = env("MINIO_BUCKET", "lakehouse")
    plan: list[tuple[str, str, int, int]] = []
    for layer in layers:
        _, prefixes = layer_config(layer)
        for prefix in prefixes:
            count, size = list_objects(s3, bucket, prefix)
            plan.append((layer, prefix, count, size))
            print(f"PLAN {layer} {prefix} objects={count} bytes={size}")

    if not args.confirm:
        print("DRY_RUN=PASS (no data changed); rerun with --confirm to delete exactly these prefixes")
        return 0

    for layer in layers:
        names, prefixes = layer_config(layer)
        drop_catalog_tables(layer, names)
        if not args.minio_only:
            drop_clickhouse_objects(layer)
        for prefix in prefixes:
            deleted, size = delete_prefix(s3, bucket, prefix)
            print(f"DELETED {layer} {prefix} objects={deleted} bytes={size}")
    if args.delete_local_silver:
        local_silver = (PROJECT_ROOT / "data" / "silver" / "latest").resolve()
        expected_parent = (PROJECT_ROOT / "data" / "silver").resolve()
        if local_silver.parent != expected_parent or local_silver.name != "latest":
            raise RuntimeError(f"Refusing unexpected local cleanup target: {local_silver}")
        if local_silver.exists():
            shutil.rmtree(local_silver)
            print(f"LOCAL_DELETED {local_silver}")
    print("RESET_LAYERS=PASS")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
