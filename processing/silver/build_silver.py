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
import pyarrow.compute as pc
import pyarrow.parquet as pq
from botocore.exceptions import ClientError
from dotenv import load_dotenv
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import assign_fresh_schema_ids
from pyiceberg.transforms import IdentityTransform
import yaml
import duckdb

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from ingestion.python.ingest_landing import discover_sources, env_value, normalize_endpoint, sha256_file


DEFAULT_OUTPUT = PROJECT_ROOT / "data" / "silver" / "latest"
DEFAULT_TRANSFORM_CONFIG = PROJECT_ROOT / "config" / "silver_transform.yml"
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

YELLOW_SOURCE_TO_SILVER = {
    "VendorID": "vendor_id",
    "tpep_pickup_datetime": "pickup_datetime",
    "tpep_dropoff_datetime": "dropoff_datetime",
    "passenger_count": "passenger_count",
    "trip_distance": "trip_distance",
    "RatecodeID": "rate_code_id",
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
}

SOURCE_TO_SILVER = YELLOW_SOURCE_TO_SILVER

SILVER_DATA_COLUMNS = [
    "source_month", "source_file", "pipeline_run_id", "ingestion_ts", "source_checksum",
    "vendor_id", "pickup_datetime", "dropoff_datetime",
    "passenger_count", "trip_distance", "rate_code_id", "pu_location_id", "do_location_id",
    "payment_type", "fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount",
    "improvement_surcharge", "total_amount", "congestion_surcharge",
    "pickup_borough", "pickup_zone", "pickup_service_zone",
    "dropoff_borough", "dropoff_zone", "dropoff_service_zone",
]

SILVER_NUMERIC_TYPES = {
    "vendor_id": pa.int32(),
    "passenger_count": pa.int64(),
    "trip_distance": pa.float64(),
    "rate_code_id": pa.int64(),
    "pu_location_id": pa.int32(),
    "do_location_id": pa.int32(),
    "payment_type": pa.int64(),
    "fare_amount": pa.float64(),
    "extra": pa.float64(),
    "mta_tax": pa.float64(),
    "tip_amount": pa.float64(),
    "tolls_amount": pa.float64(),
    "improvement_surcharge": pa.float64(),
    "total_amount": pa.float64(),
    "congestion_surcharge": pa.float64(),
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


def load_transform_config(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as handle:
        config = yaml.safe_load(handle) or {}
    if not isinstance(config, dict) or not isinstance(config.get("silver"), dict):
        raise ValueError(f"Invalid Silver transformation configuration: {path}")
    return config


def canonicalize(
    raw: pa.Table,
    source_month: str,
    source_file: str,
    run_id: str,
    checksum: str,
    mapping: dict[str, str] | None = None,
    drop_source_columns: list[str] | None = None,
    required_not_null_columns: list[str] | None = None,
    outlier_rules: dict[str, list[float]] | None = None,
    date_range: dict[str, Any] | None = None,
    temporal_rule: dict[str, Any] | None = None,
    non_negative_columns: list[str] | None = None,
    deduplicate_exact_rows: bool = True,
) -> pa.Table:
    mapping = mapping or SOURCE_TO_SILVER
    dropped = set(drop_source_columns or [])
    effective_mapping = {source: target for source, target in mapping.items() if source not in dropped}
    missing = [name for name in effective_mapping if name not in raw.column_names]
    if missing:
        raise ValueError(f"Missing required source columns: {', '.join(missing)}")

    selected = raw.select(list(effective_mapping))
    selected = selected.rename_columns(list(effective_mapping.values()))
    for column_name, target_type in SILVER_NUMERIC_TYPES.items():
        if column_name not in selected.column_names:
            continue
        column_index = selected.column_names.index(column_name)
        casted = pc.cast(selected[column_name], target_type, safe=False)
        selected = selected.set_column(column_index, column_name, casted)
    if required_not_null_columns:
        missing_required = [name for name in required_not_null_columns if name not in selected.column_names]
        if missing_required:
            raise ValueError(
                "Silver required_not_null_columns are missing after mapping: "
                + ", ".join(missing_required)
            )
        valid_rows = pa.array([True] * selected.num_rows, type=pa.bool_())
        for column_name in required_not_null_columns:
            valid_rows = pc.and_kleene(valid_rows, pc.is_valid(selected[column_name]))
        selected = selected.filter(valid_rows)
    # Remove physically impossible values before writing Silver. These are
    # hard analytical validity limits, not statistical winsorization: valid
    # values are retained and only impossible/extreme source records are
    # quarantined by omission from the clean Silver contract.
    if outlier_rules:
        valid_rows = pa.array([True] * selected.num_rows, type=pa.bool_())
        for column_name, bounds in outlier_rules.items():
            if column_name not in selected.column_names or len(bounds) != 2:
                continue
            lower, upper = bounds
            valid_rows = pc.and_kleene(
                valid_rows,
                pc.and_kleene(
                    pc.greater_equal(selected[column_name], pa.scalar(lower)),
                    pc.less_equal(selected[column_name], pa.scalar(upper)),
                ),
            )
        selected = selected.filter(valid_rows)

    if date_range:
        pickup_column = str(date_range.get("pickup_column", "pickup_datetime"))
        start_value = date_range.get("start_inclusive")
        end_value = date_range.get("end_exclusive")
        if pickup_column in selected.column_names and start_value and end_value:
            pickup_type = selected[pickup_column].type
            start = pa.scalar(datetime.fromisoformat(str(start_value)), type=pickup_type)
            end = pa.scalar(datetime.fromisoformat(str(end_value)), type=pickup_type)
            valid_dates = pc.and_kleene(
                pc.greater_equal(selected[pickup_column], start),
                pc.less(selected[pickup_column], end),
            )
            selected = selected.filter(valid_dates)

    if temporal_rule and bool(temporal_rule.get("require_pickup_before_dropoff", True)):
        pickup_column = str(temporal_rule.get("pickup_column", "pickup_datetime"))
        dropoff_column = str(temporal_rule.get("dropoff_column", "dropoff_datetime"))
        if pickup_column in selected.column_names and dropoff_column in selected.column_names:
            selected = selected.filter(
                pc.less(selected[pickup_column], selected[dropoff_column])
            )

    for column_name in non_negative_columns or []:
        if column_name in selected.column_names:
            selected = selected.filter(
                pc.greater_equal(selected[column_name], pa.scalar(0, type=selected[column_name].type))
            )

    if deduplicate_exact_rows:
        # Deduplicate the canonical business row before adding lineage columns.
        # This ensures source_file/pipeline timestamps cannot make an exact
        # duplicate look like a different analytical trip.
        connection = duckdb.connect()
        try:
            connection.register("canonical_rows", selected)
            selected = connection.execute(
                "SELECT DISTINCT * FROM canonical_rows"
            ).to_arrow_table()
        finally:
            connection.close()

    service_count = selected.num_rows
    technical = pa.table(
        {
            "source_month": pa.array([source_month] * service_count, type=pa.string()),
            "source_file": pa.array([source_file] * service_count, type=pa.string()),
            "pipeline_run_id": pa.array([run_id] * service_count, type=pa.string()),
            "ingestion_ts": pa.array(
                [datetime.now(timezone.utc)] * service_count,
                type=pa.timestamp("us", tz="UTC"),
            ),
            "source_checksum": pa.array([checksum] * service_count, type=pa.string()),
        }
    )
    combined = pa.Table.from_arrays(
        [*technical.columns, *selected.columns],
        schema=pa.schema([*technical.schema, *selected.schema]),
    )
    # DuckDB can materialize a timezone-aware Arrow timestamp using the host
    # timezone even though the contract is UTC. Iceberg schema conversion
    # requires one stable timezone, so cast it back before writing.
    ingestion_index = combined.column_names.index("ingestion_ts")
    ingestion_utc = pc.cast(combined["ingestion_ts"], pa.timestamp("us", tz="UTC"))
    return combined.set_column(ingestion_index, "ingestion_ts", ingestion_utc)


def read_zone_lookup(path: Path) -> pa.Table:
    """Read the standard four-column TLC zone lookup."""
    raw = pacsv.read_csv(path)
    aliases = {
        "locationid": "LocationID",
        "location_id": "LocationID",
        "borough": "Borough",
        "zone": "Zone",
        "service_zone": "service_zone",
    }
    normalized_names = [aliases.get(str(name).strip().lower(), str(name)) for name in raw.column_names]
    raw = raw.rename_columns(normalized_names)
    # The standard TLC lookup supplied with this project contains four
    # descriptive columns. Coordinates are not part of the notebook contract
    # and must not be fabricated when they are absent from the source.
    required = ["LocationID", "Borough", "Zone", "service_zone"]
    missing = [column for column in required if column not in raw.column_names]
    if missing:
        raise ValueError(
            "Taxi-zone lookup is missing required columns: "
            + ", ".join(missing)
        )

    table = pa.table(
        {
            "location_id": pc.cast(raw["LocationID"], pa.int32(), safe=False),
            "borough": raw["Borough"].cast(pa.string()),
            "zone": raw["Zone"].cast(pa.string()),
            "service_zone": raw["service_zone"].cast(pa.string()),
        }
    )
    connection = duckdb.connect()
    try:
        connection.register("zone_lookup_raw", table)
        return connection.execute(
            """
            select location_id, borough, zone, service_zone
            from zone_lookup_raw
            where location_id is not null
              and borough is not null
              and zone is not null
              and service_zone is not null
            qualify row_number() over (partition by location_id order by location_id) = 1
            order by location_id
            """
        ).to_arrow_table()
    finally:
        connection.close()


def join_zone_lookup(trips: pa.Table, zones: pa.Table) -> pa.Table:
    """Join the standard four-column TLC zone lookup into clean Silver rows.

    The standard NYC TLC lookup contains descriptive zone attributes only:
    ``LocationID``, ``Borough``, ``Zone`` and ``service_zone``.  Coordinates
    must not be fabricated when they are absent from the supplied lookup.
    """
    connection = duckdb.connect()
    try:
        connection.register("clean_trips", trips)
        connection.register("zone_lookup", zones)
        result = connection.execute(
            """
            select
                t.*,
                p.borough as pickup_borough,
                p.zone as pickup_zone,
                p.service_zone as pickup_service_zone,
                d.borough as dropoff_borough,
                d.zone as dropoff_zone,
                d.service_zone as dropoff_service_zone
            from clean_trips t
            inner join zone_lookup p on t.pu_location_id = p.location_id
            inner join zone_lookup d on t.do_location_id = d.location_id
            """
        ).to_arrow_table()
        ingestion_index = result.column_names.index("ingestion_ts")
        return result.set_column(
            ingestion_index,
            "ingestion_ts",
            pc.cast(result["ingestion_ts"], pa.timestamp("us", tz="UTC")),
        )
    finally:
        connection.close()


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


def get_or_create_table(
    catalog: Any,
    identifier: str,
    arrow_schema: pa.Schema,
    location: str,
    partition_column: str | None = "source_month",
):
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
        partition_spec = PartitionSpec()
        if partition_column:
            source_field = iceberg_schema.find_field(partition_column)
            partition_spec = PartitionSpec(
                PartitionField(
                    source_id=source_field.field_id,
                    field_id=1000,
                    transform=IdentityTransform(),
                    name=partition_column,
                ),
            )
        return catalog.create_table(
            identifier,
            schema=iceberg_schema,
            location=location,
            partition_spec=partition_spec,
        )


def create_run_branch(table: Any, run_id: str) -> str | None:
    """Create an isolated Iceberg branch when a released snapshot exists."""
    snapshot = table.current_snapshot()
    if snapshot is None:
        return None
    branch = "run_" + "".join(character if character.isalnum() else "_" for character in run_id.lower())
    refs = table.refs()
    if branch in refs:
        table.manage_snapshots().remove_branch(branch).commit()
        table.refresh()
    table.manage_snapshots().create_branch(snapshot.snapshot_id, branch).commit()
    table.refresh()
    return branch


def promote_run_branch(table: Any, branch: str | None) -> None:
    if branch is None:
        return
    table.manage_snapshots().set_current_snapshot(ref_name=branch).commit()
    table.refresh()
    table.manage_snapshots().remove_branch(branch).commit()
    table.refresh()


def discard_run_branch(table: Any, branch: str | None) -> None:
    if branch is None:
        return
    try:
        table.manage_snapshots().remove_branch(branch).commit()
        table.refresh()
    except Exception:
        # The release remains safe because main was never moved to the branch.
        pass


def write_manifest(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=MANIFEST_FIELDS)
        writer.writeheader()
        writer.writerows(rows)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build canonical Silver Parquet and Iceberg for Yellow TLC")
    parser.add_argument("--transform-config", default=str(DEFAULT_TRANSFORM_CONFIG))
    parser.add_argument("--bucket", default=env_value("MINIO_BUCKET", default="lakehouse"))
    parser.add_argument("--bronze-prefix", default=env_value("BRONZE_PREFIX", default="bronze/nyc_tlc"))
    parser.add_argument("--source-dir", default=None, help="Local source for smoke tests; default reads MinIO Bronze")
    parser.add_argument("--year", default=env_value("DATA_YEAR", default="2024"))
    parser.add_argument("--output-dir", default=str(DEFAULT_OUTPUT))
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--skip-iceberg", action="store_true", help="Only write local Silver Parquet for a smoke test")
    parser.add_argument(
        "--keep-local-parquet",
        action="store_true",
        help="Keep a diagnostic local Parquet copy; default writes the Silver layer only to MinIO Iceberg",
    )
    parser.add_argument(
        "--replace",
        action="store_true",
        help="Deprecated compatibility flag; Silver is promoted by Iceberg snapshot/branch, never dropped first",
    )
    return parser.parse_args()


def main() -> int:
    load_dotenv(PROJECT_ROOT / ".env")
    args = parse_args()
    transform_config_path = Path(args.transform_config).expanduser().resolve()
    transform_config = load_transform_config(transform_config_path)
    transform_silver = transform_config["silver"]
    mapping = transform_silver.get("column_mapping", SOURCE_TO_SILVER)
    if not isinstance(mapping, dict) or not mapping:
        raise ValueError("Silver transformation column_mapping must be a non-empty mapping")
    dropped_columns = transform_silver.get("drop_source_columns", [])
    if not isinstance(dropped_columns, list):
        raise ValueError("Silver transformation drop_source_columns must be a list")
    compression = str(transform_silver.get("parquet_compression", "zstd"))
    clean_nulls = bool(transform_silver.get("clean_nulls", not transform_silver.get("preserve_nulls", True)))
    required_not_null_columns = transform_silver.get("required_not_null_columns", []) if clean_nulls else []
    if not isinstance(required_not_null_columns, list):
        raise ValueError("Silver transformation required_not_null_columns must be a list")
    outlier_rules = transform_silver.get("outlier_rules", {})
    if not isinstance(outlier_rules, dict):
        raise ValueError("Silver transformation outlier_rules must be a mapping")
    date_range = transform_silver.get("date_range", {})
    temporal_rule = transform_silver.get("temporal_rule", {})
    non_negative_columns = transform_silver.get("non_negative_columns", [])
    if not isinstance(date_range, dict) or not isinstance(temporal_rule, dict):
        raise ValueError("Silver date_range and temporal_rule must be mappings")
    if not isinstance(non_negative_columns, list):
        raise ValueError("Silver non_negative_columns must be a list")
    deduplicate_exact_rows = bool(transform_silver.get("deduplicate_exact_rows", True))
    run_id = args.run_id or f"silver-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    output_dir = Path(args.output_dir).expanduser().resolve()
    output_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = output_dir / "silver_manifest.csv"
    rows: list[dict[str, Any]] = []
    s3 = None if args.source_dir else s3_client()
    catalog = None if args.skip_iceberg else load_iceberg_catalog()
    trip_table = None
    zone_table = None
    trip_branch = None
    zone_branch = None

    with tempfile.TemporaryDirectory(prefix="nyc-tlc-silver-") as temp_name:
        temp_dir = Path(temp_name)
        if args.source_dir:
            sources = discover_sources(Path(args.source_dir).resolve(), str(args.year))
        else:
            sources = [
                (f"{args.year}-{month:02d}", Path(f"{service}_tripdata_{args.year}-{month:02d}.parquet"), "parquet")
                for month in range(1, 13)
                for service in ("yellow",)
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
            if args.keep_local_parquet or args.skip_iceberg:
                shutil.copy2(lookup_local, output_dir / "taxi_zone_lookup.csv")
            lookup_table = read_zone_lookup(lookup_local)
            if not args.skip_iceberg:
                zone_table = get_or_create_table(
                    catalog,
                    "silver.taxi_zone",
                    lookup_table.schema,
                    f"s3://{args.bucket}/iceberg/silver/taxi_zone",
                    partition_column=None,
                )
                zone_branch = create_run_branch(zone_table, run_id)
                if zone_table.current_snapshot() is None:
                    zone_table.append(lookup_table, snapshot_properties={"pipeline_run_id": run_id})
                else:
                    zone_table.overwrite(
                        lookup_table,
                        snapshot_properties={"pipeline_run_id": run_id},
                        branch=zone_branch,
                    )
        else:
            raise ValueError("taxi_zone_lookup.csv is required to build the joined Silver contract")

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
                service = "yellow"
                if not local_path.name.startswith("yellow_tripdata_"):
                    raise ValueError(f"Unsupported service in source file: {local_path.name}")
                source_mapping = YELLOW_SOURCE_TO_SILVER
                raw = pq.read_table(local_path)
                canonical = canonicalize(
                    raw,
                    source_month,
                    local_path.name,
                    run_id,
                    checksum,
                    mapping=source_mapping,
                    drop_source_columns=dropped_columns,
                    required_not_null_columns=required_not_null_columns,
                    outlier_rules=outlier_rules,
                    date_range=date_range,
                    temporal_rule=temporal_rule,
                    non_negative_columns=non_negative_columns,
                    deduplicate_exact_rows=deduplicate_exact_rows,
                )
                canonical = join_zone_lookup(canonical, lookup_table)
                output_path = output_dir / f"{service}_trips_{source_month}.parquet"
                if args.keep_local_parquet or args.skip_iceberg:
                    pq.write_table(canonical, output_path, compression=compression)
                identifier = "silver.tlc_trips"
                if not args.skip_iceberg:
                    if trip_table is None:
                        trip_table = get_or_create_table(
                            catalog,
                            identifier,
                            canonical.schema,
                            f"s3://{args.bucket}/iceberg/silver/tlc_trips",
                        )
                        trip_branch = create_run_branch(trip_table, run_id)
                    snapshot_properties = {
                        "pipeline_run_id": run_id,
                        "source_month": source_month,
                    }
                    if trip_table.current_snapshot() is None:
                        # PyIceberg treats an explicit branch=None as an
                        # unreferenced snapshot. Commit January to main first,
                        # then create the isolated run branch for February+
                        # and promote that branch only after all 12 months pass.
                        trip_table.append(canonical, snapshot_properties=snapshot_properties)
                        trip_table.refresh()
                        trip_branch = create_run_branch(trip_table, run_id)
                    else:
                        # Replace the month partition instead of blindly
                        # appending it. If a run is interrupted after January
                        # and retried, January is rewritten once rather than
                        # duplicated.
                        trip_table.dynamic_partition_overwrite(
                            canonical,
                            snapshot_properties=snapshot_properties,
                            branch=trip_branch,
                        )
                rows.append(
                    {
                        "pipeline_run_id": run_id,
                        "source_month": source_month,
                        "source_file": local_path.name,
                        "source_sha256": checksum,
                        "source_rows": raw.num_rows,
                        "silver_rows": canonical.num_rows,
                        "silver_path": (
                            str(output_path)
                            if args.keep_local_parquet or args.skip_iceberg
                            else f"s3://{args.bucket}/iceberg/silver/tlc_trips"
                        ),
                        "iceberg_table": "silver.tlc_trips" if not args.skip_iceberg else "",
                        "status": "succeeded",
                        "error": "",
                    }
                )
                print(f"SILVER_OK {service} {source_month} rows={canonical.num_rows}")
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
        if trip_table is not None:
            discard_run_branch(trip_table, trip_branch)
        if zone_table is not None:
            discard_run_branch(zone_table, zone_branch)
        return 1
    if trip_table is not None:
        promote_run_branch(trip_table, trip_branch)
    if zone_table is not None:
        promote_run_branch(zone_table, zone_branch)
    print(f"SILVER_GATE=PASS files={len(rows)} service=yellow run_id={run_id}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
