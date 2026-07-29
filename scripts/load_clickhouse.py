"""Create ClickHouse serving tables and load Silver Parquet through HTTP."""

from __future__ import annotations

import argparse
import os
from pathlib import Path
from urllib.parse import urlencode
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parents[1]


def parse_args():
    parser = argparse.ArgumentParser(description="Load Silver Parquet into ClickHouse")
    parser.add_argument("--silver-dir", default=str(PROJECT_ROOT / "data" / "silver" / "latest"))
    parser.add_argument("--replace", action="store_true", help="Truncate serving tables before loading")
    return parser.parse_args()


def ch_request(query: str, body: bytes | None = None) -> str:
    host = os.getenv("CLICKHOUSE_HOST", "localhost")
    port = os.getenv("CLICKHOUSE_HTTP_PORT", "8123")
    params = {"query": query, "user": os.getenv("CLICKHOUSE_USER", "default"), "password": os.getenv("CLICKHOUSE_PASSWORD", "")}
    request = Request(f"http://{host}:{port}/?{urlencode(params)}", data=body, method="POST")
    try:
        with urlopen(request, timeout=300) as response:
            return response.read().decode("utf-8", errors="replace")
    except HTTPError as exc:
        details = exc.read().decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"ClickHouse HTTP {exc.code}: {details}") from exc


def main() -> int:
    load_dotenv(PROJECT_ROOT / ".env")
    args = parse_args()
    silver_dir = Path(args.silver_dir).resolve()
    files = sorted(silver_dir.glob("yellow_trips_*.parquet"))
    if len(files) != 12:
        raise SystemExit(f"Expected 12 Silver Parquet files, found {len(files)}")

    ch_request("CREATE DATABASE IF NOT EXISTS silver")
    ch_request("CREATE DATABASE IF NOT EXISTS gold")
    ch_request(
        """CREATE TABLE IF NOT EXISTS silver.yellow_trips (
            source_month String, source_file String, pipeline_run_id String,
            ingestion_ts DateTime64(6, 'UTC'), source_checksum String,
            vendor_id Nullable(Int32), pickup_datetime Nullable(DateTime64(6)),
            dropoff_datetime Nullable(DateTime64(6)), passenger_count Nullable(Int64),
            trip_distance Nullable(Float64), rate_code_id Nullable(Int64),
            store_and_forward_flag Nullable(String), pu_location_id Nullable(Int32),
            do_location_id Nullable(Int32), payment_type Nullable(Int64),
            fare_amount Nullable(Float64), extra Nullable(Float64), mta_tax Nullable(Float64),
            tip_amount Nullable(Float64), tolls_amount Nullable(Float64),
            improvement_surcharge Nullable(Float64), total_amount Nullable(Float64),
            congestion_surcharge Nullable(Float64), airport_fee Nullable(Float64)
        ) ENGINE = MergeTree ORDER BY (
            source_month,
            ifNull(pickup_datetime, toDateTime64('1970-01-01 00:00:00', 6, 'UTC')),
            ifNull(pu_location_id, 0)
        )"""
    )
    ch_request(
        """CREATE TABLE IF NOT EXISTS silver.taxi_zone (
            LocationID Int32, Borough String, Zone String, service_zone String
        ) ENGINE = MergeTree ORDER BY LocationID"""
    )
    if args.replace:
        ch_request("TRUNCATE TABLE silver.yellow_trips")
        ch_request("TRUNCATE TABLE silver.taxi_zone")

    for path in files:
        body = path.read_bytes()
        ch_request("INSERT INTO silver.yellow_trips FORMAT Parquet", body)
        print(f"CLICKHOUSE_OK {path.name} bytes={len(body)}")
    lookup = silver_dir / "taxi_zone_lookup.csv"
    if lookup.exists():
        ch_request("INSERT INTO silver.taxi_zone FORMAT CSVWithNames", lookup.read_bytes())
    print("CLICKHOUSE_GATE=PASS")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
