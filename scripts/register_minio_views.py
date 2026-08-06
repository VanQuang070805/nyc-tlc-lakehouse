"""Register MinIO Iceberg tables as ClickHouse external views.

The views contain no ClickHouse data parts. Every query is evaluated against
Iceberg files in MinIO through the IcebergS3 table function.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path
from urllib.parse import urlparse

import requests
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from processing.silver.build_silver import load_iceberg_catalog  # noqa: E402
SILVER_TABLES = ["tlc_trips", "taxi_zone"]
GOLD_TABLES = [
    "dim_date",
    "dim_payment",
    "dim_rate_code",
    "dim_vendor",
    "dim_zone",
    "fact_trip",
]
GOLD_VIEWS: list[str] = []
OLD_GOLD_OBJECTS = GOLD_TABLES + GOLD_VIEWS + [
    "dim_dropoff_location",
    "dim_payment_type",
    "dim_pickup_location",
    "fct_daily_trips",
    "fct_trips",
    "stg_yellow_trips",
    "stg_taxi_zone",
    "snap_dim_payment_type",
    "snap_dim_rate_code",
    "snap_dim_vendor",
    "snap_dim_zone",
]


def run(query: str) -> str:
    host = os.getenv("CLICKHOUSE_HOST", "localhost")
    port = os.getenv("CLICKHOUSE_HTTP_PORT", "8123")
    response = requests.post(
        f"http://{host}:{port}",
        params={"query": query},
        auth=(os.getenv("CLICKHOUSE_USER", "default"), os.getenv("CLICKHOUSE_PASSWORD", "")),
        timeout=180,
    )
    if response.status_code != 200:
        raise RuntimeError(f"ClickHouse query failed ({response.status_code}): {response.text[:2000]}")
    return response.text.strip()


def iceberg_source(prefix: str) -> str:
    endpoint = os.getenv("MINIO_ENDPOINT_CONTAINER", "http://host.docker.internal:9000")
    if not endpoint.startswith("http://") and not endpoint.startswith("https://"):
        endpoint = f"http://{endpoint}"
    endpoint = endpoint.rstrip("/")
    bucket = os.getenv("MINIO_BUCKET", "lakehouse")
    access = os.getenv("MINIO_ACCESS_KEY", os.getenv("MINIO_ROOT_USER", ""))
    secret = os.getenv("MINIO_SECRET_KEY", os.getenv("MINIO_ROOT_PASSWORD", ""))
    uri = f"{endpoint}/{bucket}/{prefix.strip('/')}/"
    return f"icebergS3('{uri}', '{access}', '{secret}')"


def iceberg_source_for_table(identifier: str) -> str:
    """Resolve the active Iceberg catalog location for a promoted release."""
    location = load_iceberg_catalog().load_table(identifier).location()
    parsed = urlparse(location)
    if parsed.scheme != "s3" or not parsed.netloc:
        raise ValueError(f"Unsupported Iceberg location for {identifier}: {location}")
    prefix = f"{parsed.netloc}/{parsed.path.strip('/')}"
    endpoint = os.getenv("MINIO_ENDPOINT_CONTAINER", "http://host.docker.internal:9000")
    if not endpoint.startswith(("http://", "https://")):
        endpoint = f"http://{endpoint}"
    access = os.getenv("MINIO_ACCESS_KEY", os.getenv("MINIO_ROOT_USER", ""))
    secret = os.getenv("MINIO_SECRET_KEY", os.getenv("MINIO_ROOT_PASSWORD", ""))
    return f"icebergS3('{endpoint.rstrip('/')}/{prefix}/', '{access}', '{secret}')"


def drop_object(database: str, name: str) -> None:
    # ClickHouse stores views and tables in the same namespace. Both statements
    # are intentionally issued so this works after either old architecture.
    for statement in (f"DROP TABLE IF EXISTS {database}.{name}", f"DROP VIEW IF EXISTS {database}.{name}"):
        try:
            run(statement)
        except RuntimeError:
            # The first statement can fail when the object is the other kind;
            # the second statement then removes it.
            continue


def create_external_view(database: str, name: str, prefix: str) -> None:
    drop_object(database, name)
    run(f"CREATE VIEW {database}.{name} AS SELECT * FROM {iceberg_source(prefix)}")


def create_catalog_external_view(database: str, name: str, identifier: str) -> None:
    drop_object(database, name)
    run(f"CREATE VIEW {database}.{name} AS SELECT * FROM {iceberg_source_for_table(identifier)}")


def create_staging_views() -> None:
    """Expose dbt-compatible staging views over the Silver Iceberg views.

    These are query definitions only. They do not create ClickHouse data
    parts and keep the dbt tests/models compatible after Gold is published to
    MinIO.
    """
    drop_object("gold", "stg_yellow_trips")
    run(
        """CREATE VIEW gold.stg_yellow_trips AS
        SELECT
            cityHash64(concat(
                source_file, '|', toString(pickup_datetime), '|',
                toString(dropoff_datetime), '|', toString(vendor_id), '|',
                toString(pu_location_id), '|', toString(do_location_id), '|',
                toString(passenger_count), '|', toString(trip_distance), '|',
                toString(rate_code_id), '|', toString(payment_type), '|',
                toString(fare_amount), '|', toString(extra), '|', toString(mta_tax), '|',
                toString(tip_amount), '|', toString(tolls_amount), '|',
                toString(improvement_surcharge), '|', toString(congestion_surcharge), '|',
                toString(total_amount)
            )) AS silver_row_id,
            source_month,
            source_file,
            pipeline_run_id,
            ingestion_ts,
            source_checksum,
            pickup_datetime,
            dropoff_datetime,
            vendor_id,
            pu_location_id,
            do_location_id,
            passenger_count,
            trip_distance,
            rate_code_id,
            payment_type,
            fare_amount,
            extra,
            mta_tax,
            tip_amount,
            tolls_amount,
            improvement_surcharge,
            congestion_surcharge,
            total_amount
        FROM silver.tlc_trips"""
    )

    drop_object("gold", "stg_taxi_zone")
    run(
        """CREATE VIEW gold.stg_taxi_zone AS
        SELECT
            toInt32(location_id) AS location_id,
            toString(borough) AS borough,
            toString(zone) AS zone,
            toString(service_zone) AS service_zone
        FROM silver.taxi_zone"""
    )


def gold_iceberg_prefix() -> str:
    return os.getenv("GOLD_ICEBERG_PREFIX", "iceberg/gold").strip("/")


def register_silver_views() -> dict[str, int]:
    load_dotenv(PROJECT_ROOT / ".env")
    run("CREATE DATABASE IF NOT EXISTS silver")
    # Silver is now read directly from MinIO Iceberg; no Silver MergeTree table
    # remains in ClickHouse after this operation.
    for name in ["tlc_trips", "taxi_zone", "yellow_trips", "green_trips"]:
        drop_object("silver", name)
    create_catalog_external_view("silver", "tlc_trips", "silver.tlc_trips")
    create_catalog_external_view("silver", "taxi_zone", "silver.taxi_zone")
    return {
        "silver.tlc_trips": int(run("SELECT count() FROM silver.tlc_trips")),
        "silver.taxi_zone": int(run("SELECT count() FROM silver.taxi_zone")),
    }


def register_all_views() -> dict[str, int]:
    run("CREATE DATABASE IF NOT EXISTS gold")
    register_silver_views()

    # Remove dbt's transient physical Gold objects and replace them with views
    # over the already validated MinIO Iceberg publication.
    drop_gold_objects()
    for name in GOLD_TABLES:
        create_catalog_external_view("gold", name, f"gold.{name}")
    create_staging_views()

    return {
        "silver.tlc_trips": int(run("SELECT count() FROM silver.tlc_trips")),
        "silver.taxi_zone": int(run("SELECT count() FROM silver.taxi_zone")),
        "gold.fact_trip": int(run("SELECT count() FROM gold.fact_trip SETTINGS max_threads=2")),
        "gold.dim_date": int(run("SELECT count() FROM gold.dim_date")),
    }


def drop_gold_objects() -> None:
    run("CREATE DATABASE IF NOT EXISTS gold")
    for name in OLD_GOLD_OBJECTS:
        drop_object("gold", name)


def main() -> int:
    load_dotenv(PROJECT_ROOT / ".env")
    if "--silver-only" in os.sys.argv:
        checks = register_silver_views()
        print("MINIO_SILVER_VIEWS_REGISTERED=PASS")
    elif "--prepare-gold" in os.sys.argv:
        drop_gold_objects()
        print("GOLD_STAGING_READY=PASS")
        return 0
    else:
        checks = register_all_views()
        print("MINIO_VIEWS_REGISTERED=PASS")
    for name, count in checks.items():
        print(f"{name}={count}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
