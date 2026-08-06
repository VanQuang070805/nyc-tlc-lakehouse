"""Publish validated ClickHouse Gold results as Iceberg tables in MinIO.

ClickHouse is used only as the compute/query engine during publication. The
published Gold data lives in MinIO under the Iceberg warehouse. The script
streams Arrow record batches from ClickHouse so the 37-million-row fact is not
materialized in Python memory.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

import clickhouse_connect
import pyarrow as pa
from dotenv import load_dotenv
from pyiceberg.catalog import Catalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import assign_fresh_schema_ids
from pyiceberg.transforms import IdentityTransform

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from processing.silver.build_silver import load_iceberg_catalog  # noqa: E402
from ingestion.python.ingest_landing import make_s3_client  # noqa: E402
from validation.governance.audit_log import append_local_event, sanitize_error, upload_event, utc_iso  # noqa: E402


PHYSICAL_GOLD_TABLES = [
    "dim_date",
    "dim_payment",
    "dim_rate_code",
    "dim_vendor",
    "dim_zone",
    "fact_trip",
]
LOGICAL_GOLD_VIEWS: list[str] = []
SCD2_BUSINESS_KEYS = {
    "dim_payment": "payment_type_id",
    "dim_rate_code": "rate_code_id",
    "dim_vendor": "vendor_id",
    "dim_zone": "location_id",
}


def env(name: str, default: str = "") -> str:
    return os.getenv(name, default)


def publish_release_manifest(s3: Any, bucket: str, release: dict[str, Any]) -> str:
    """Publish the verified Gold release manifest beside the Iceberg metadata."""
    tables = [
        {
            "table": row["table"],
            "row_count": row["row_count"],
            "storage": "MinIO Apache Iceberg",
            "serving_engine": "ClickHouse external view",
        }
        for row in release.get("physical_tables", [])
    ]
    fact_rows = next(row["row_count"] for row in tables if row["table"] == "gold.fact_trip")
    payload = {
        "layer": "gold",
        "status": "released",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "source": "dbt build/test + Gold Iceberg publication",
        "serving_engine": "ClickHouse external views",
        "tables": tables,
        "fact_rows": fact_rows,
        "note": "Gold data is stored in MinIO Iceberg; ClickHouse reads it through external views.",
    }
    body = json.dumps(payload, indent=2, ensure_ascii=False).encode("utf-8")
    key = f"{env('GOLD_MANIFEST_PREFIX', 'iceberg/gold/_metadata').strip('/')}/gold_manifest.json"
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=body,
        ContentType="application/json",
        Metadata={"layer": "gold", "status": "released"},
    )
    head = s3.head_object(Bucket=bucket, Key=key)
    if int(head.get("ContentLength", -1)) != len(body):
        raise RuntimeError(f"Gold manifest verification failed at s3://{bucket}/{key}")
    return f"s3://{bucket}/{key}"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Publish ClickHouse Gold into MinIO Iceberg")
    parser.add_argument("--bucket", default=env("MINIO_BUCKET", "lakehouse"))
    parser.add_argument(
        "--gold-prefix",
        default=env("GOLD_ICEBERG_PREFIX", "iceberg/gold"),
        help="MinIO prefix containing the Gold Iceberg tables",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=500_000,
        help="ClickHouse Arrow block size; lower this if RAM is constrained",
    )
    parser.add_argument(
        "--replace",
        action="store_true",
        help="Replace existing Gold Iceberg tables after they have been rebuilt",
    )
    parser.add_argument(
        "--fact-by-month",
        action="store_true",
        help="Publish fact_trip with one ClickHouse query per source_month",
    )
    parser.add_argument(
        "--fact-shards",
        type=int,
        default=1,
        help="Split each source month into deterministic hash shards to cap query memory",
    )
    parser.add_argument(
        "--manifest-path",
        default=str(PROJECT_ROOT / "data" / "metadata" / "gold_iceberg_manifest.json"),
    )
    parser.add_argument(
        "--run-id",
        default=None,
        help="Stable release identifier used for staging, retry and audit",
    )
    return parser.parse_args()


def clickhouse_client() -> Any:
    return clickhouse_connect.get_client(
        host=env("CLICKHOUSE_HOST", "localhost"),
        port=int(env("CLICKHOUSE_HTTP_PORT", "8123")),
        username=env("CLICKHOUSE_USER", "default"),
        password=env("CLICKHOUSE_PASSWORD", ""),
        connect_timeout=10,
        send_receive_timeout=600,
    )


def normalize_iceberg_types(batch: pa.RecordBatch) -> pa.RecordBatch:
    """Normalize integer types before appending a Gold batch to Iceberg."""
    arrays: list[pa.Array] = []
    fields: list[pa.Field] = []
    for field, column in zip(batch.schema, batch.columns):
        if pa.types.is_uint64(field.type):
            column = pa.compute.cast(column, pa.int64(), safe=False)
            field = pa.field(field.name, pa.int64(), nullable=field.nullable, metadata=field.metadata)
        arrays.append(column)
        fields.append(field)
    return pa.RecordBatch.from_arrays(arrays, schema=pa.schema(fields, metadata=batch.schema.metadata))


def create_namespace(catalog: Any, namespace: str) -> None:
    try:
        catalog.create_namespace(namespace)
    except Exception:
        # NamespaceAlreadyExists is expected on reruns. The next table
        # operation provides the real failure if the catalog is unavailable.
        pass


def create_or_replace_table(
    catalog: Any,
    identifier: str,
    arrow_schema: pa.Schema,
    location: str,
    partition_column: str | None,
    replace: bool,
    allow_existing: bool = False,
) -> Any:
    try:
        existing = catalog.load_table(identifier)
    except Exception:
        existing = None
    if existing is not None:
        if not replace:
            if allow_existing:
                return existing
            raise RuntimeError(f"Gold table already exists: {identifier}; rerun with --replace only after validation")
        # The catalog drop removes the registration. The previous data files
        # are deliberately left until the replacement publish succeeds; an
        # explicit cleanup command can remove orphaned files afterwards.
        catalog.drop_table(identifier)

    namespace = identifier.split(".", 1)[0]
    create_namespace(catalog, namespace)
    iceberg_schema = assign_fresh_schema_ids(Catalog._convert_schema_if_needed(arrow_schema, 2))
    partition_spec = PartitionSpec()
    if partition_column:
        field = iceberg_schema.find_field(partition_column)
        partition_spec = PartitionSpec(
            PartitionField(
                source_id=field.field_id,
                field_id=1000,
                transform=IdentityTransform(),
                name=partition_column,
            )
        )
    return catalog.create_table(
        identifier,
        schema=iceberg_schema,
        location=location,
        partition_spec=partition_spec,
    )


def publish_table(
    client: Any,
    catalog: Any,
    table_name: str,
    location: str,
    partition_column: str | None,
    batch_size: int,
    replace: bool,
    identifier: str | None = None,
    query: str | None = None,
    allow_existing: bool = False,
) -> dict[str, Any]:
    query = query or f"SELECT * FROM gold.{table_name}"
    row_count = 0
    batch_count = 0
    table = None
    pending: list[pa.RecordBatch] = []
    pending_rows = 0

    def flush_pending() -> None:
        nonlocal table, batch_count, row_count, pending, pending_rows
        if not pending:
            return
        arrow_table = pa.Table.from_batches(pending)
        if table is None:
            table = create_or_replace_table(
                catalog=catalog,
                identifier=identifier or f"gold.{table_name}",
                arrow_schema=arrow_table.schema,
                location=location,
                partition_column=partition_column,
                replace=replace,
                allow_existing=allow_existing,
            )
        table.append(arrow_table)
        row_count += arrow_table.num_rows
        batch_count += 1
        print(f"GOLD_ICEBERG_OK {table_name} batch={batch_count} rows={row_count}", flush=True)
        pending = []
        pending_rows = 0

    with client.query_arrow_stream(
        query,
        settings={"max_block_size": batch_size},
    ) as stream:
        for batch in stream:
            if batch.num_rows == 0:
                continue
            batch = normalize_iceberg_types(batch)
            pending.append(batch)
            pending_rows += batch.num_rows
            if pending_rows >= batch_size:
                flush_pending()
        flush_pending()

    if table is None:
        raise RuntimeError(f"ClickHouse returned no rows for Gold table: {table_name}")
    snapshot = table.current_snapshot()
    return {
        "table": f"gold.{table_name}",
        "location": location,
        "row_count": row_count,
        "batches": batch_count,
        "snapshot_id": snapshot.snapshot_id if snapshot else None,
        "storage": "minio_iceberg",
    }


def publish_scd2_dimension(
    client: Any,
    catalog: Any,
    table_name: str,
    stage_identifier: str,
    location: str,
    effective_at: datetime,
) -> dict[str, Any]:
    incoming = client.query_arrow(f"SELECT * FROM gold.{table_name}")
    try:
        existing = catalog.load_table(f"gold.{table_name}").scan().to_arrow()
    except Exception:
        existing = None
    merged = merge_scd2(
        existing,
        incoming,
        SCD2_BUSINESS_KEYS[table_name],
        effective_at=effective_at,
    )
    table = create_or_replace_table(
        catalog=catalog,
        identifier=stage_identifier,
        arrow_schema=merged.schema,
        location=location,
        partition_column=None,
        replace=False,
    )
    table.append(merged, snapshot_properties={"scd_type": "2"})
    snapshot = table.current_snapshot()
    print(f"GOLD_ICEBERG_OK {table_name} scd2_rows={merged.num_rows}", flush=True)
    return {
        "table": f"gold.{table_name}",
        "location": location,
        "row_count": merged.num_rows,
        "batches": 1,
        "snapshot_id": snapshot.snapshot_id if snapshot else None,
        "storage": "minio_iceberg",
        "scd_type": 2,
    }


def delete_prefix(s3: Any, bucket: str, prefix: str) -> int:
    """Delete one exact run-scoped staging prefix."""
    normalized = prefix.strip("/") + "/"
    if "/_staging/" not in f"/{normalized}":
        raise ValueError(f"Refusing to delete non-staging prefix: {normalized}")
    paginator = s3.get_paginator("list_objects_v2")
    deleted = 0
    for page in paginator.paginate(Bucket=bucket, Prefix=normalized):
        objects = [{"Key": item["Key"]} for item in page.get("Contents", [])]
        if objects:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": objects, "Quiet": True})
            deleted += len(objects)
    return deleted


def cleanup_staged_release(
    catalog: Any,
    s3: Any,
    bucket: str,
    stage_namespace: str,
    stage_prefix: str,
) -> None:
    """Remove only artifacts owned by one failed/uncommitted release."""
    active_uri = f"s3://{bucket}/{stage_prefix.strip('/')}"
    for table_name in PHYSICAL_GOLD_TABLES:
        try:
            active_table = catalog.load_table(f"gold.{table_name}")
        except Exception:
            continue
        if active_table.location().rstrip("/").startswith(active_uri.rstrip("/")):
            raise RuntimeError(
                f"Refusing cleanup: {active_uri} is the promoted location of gold.{table_name}"
            )
    try:
        identifiers = list(catalog.list_tables(stage_namespace))
    except Exception:
        identifiers = []
    for identifier in identifiers:
        try:
            catalog.drop_table(identifier)
        except Exception:
            pass
    deleted = delete_prefix(s3, bucket, stage_prefix)
    print(f"GOLD_STAGE_CLEANUP namespace={stage_namespace} objects={deleted}", flush=True)


def promote_release(
    catalog: Any,
    stage_namespace: str,
    backup_namespace: str,
    table_names: list[str],
) -> list[str]:
    """Promote staged catalog registrations and rollback catalog names on error."""
    create_namespace(catalog, "gold")
    create_namespace(catalog, backup_namespace)
    moved_backups: list[str] = []
    promoted: list[str] = []
    try:
        for table_name in table_names:
            current = f"gold.{table_name}"
            staged = f"{stage_namespace}.{table_name}"
            backup = f"{backup_namespace}.{table_name}"
            try:
                catalog.load_table(current)
            except Exception:
                current_exists = False
            else:
                current_exists = True
            if current_exists:
                catalog.rename_table(current, backup)
                moved_backups.append(table_name)
            catalog.rename_table(staged, current)
            promoted.append(table_name)
    except Exception:
        for table_name in reversed(promoted):
            try:
                catalog.rename_table(f"gold.{table_name}", f"{stage_namespace}.{table_name}")
            except Exception:
                pass
        for table_name in reversed(moved_backups):
            try:
                catalog.rename_table(f"{backup_namespace}.{table_name}", f"gold.{table_name}")
            except Exception:
                pass
        raise
    return moved_backups


def main() -> int:
    load_dotenv(PROJECT_ROOT / ".env")
    args = parse_args()
    if args.batch_size < 10_000:
        raise SystemExit("--batch-size must be at least 10000")

    release_started_at = datetime.now(timezone.utc)
    run_id = args.run_id or (
        f"gold-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid4().hex[:8]}"
    )
    safe_run_id = "".join(character if character.isalnum() else "_" for character in run_id.lower())
    stage_namespace = f"gold_stage_{safe_run_id}"
    backup_namespace = f"gold_backup_{safe_run_id}"
    stage_prefix = f"iceberg/_staging/{run_id}/gold"
    audit_started = time.monotonic()
    start_event = {
        "run_id": run_id,
        "task_name": "publish_gold_iceberg",
        "status": "started",
        "event_ts_utc": utc_iso(),
        "details": {"stage_namespace": stage_namespace, "stage_prefix": stage_prefix},
    }
    append_local_event(start_event)

    catalog = load_iceberg_catalog()
    s3 = make_s3_client()
    # A retry with the same run ID owns this exact staging namespace/prefix.
    cleanup_staged_release(catalog, s3, args.bucket, stage_namespace, stage_prefix)
    create_namespace(catalog, stage_namespace)

    if not args.replace:
        existing_targets = []
        for table_name in PHYSICAL_GOLD_TABLES:
            try:
                catalog.load_table(f"gold.{table_name}")
            except Exception:
                continue
            existing_targets.append(table_name)
        if existing_targets:
            raise RuntimeError(
                "Gold release already exists; use --replace to promote a fully validated staged release: "
                + ", ".join(existing_targets)
            )

    client = clickhouse_client()
    results: list[dict[str, Any]] = []
    backup_tables: list[str] = []
    promoted = False
    try:
        for table_name in PHYSICAL_GOLD_TABLES:
            if args.fact_by_month and table_name == "fact_trip":
                continue
            partition_column = "source_month" if table_name in {"fact_trip", "fct_daily_trips"} else None
            location = f"s3://{args.bucket}/{stage_prefix}/{table_name}"
            # The dbt dimension views already emit the complete SCD2 contract
            # (business key, surrogate key and validity metadata). Publish
            # that deterministic release as-is; future source changes create
            # new version rows in the dedicated SCD2 merge job.
            result = publish_table(
                client=client,
                catalog=catalog,
                table_name=table_name,
                location=location,
                partition_column=partition_column,
                batch_size=args.batch_size,
                replace=False,
                identifier=f"{stage_namespace}.{table_name}",
            )
            results.append(result)
        if args.fact_by_month:
            if args.fact_shards < 1:
                raise ValueError("--fact-shards must be at least 1")
            fact_results: list[dict[str, Any]] = []
            chunk_number = 0
            for index in range(1, 13):
                month = f"2024-{index:02d}"
                print(f"GOLD_FACT_MONTH_START {month}", flush=True)
                month_rows = 0
                for shard in range(args.fact_shards):
                    shard_filter = (
                        ""
                        if args.fact_shards == 1
                        else f" AND cityHash64(trip_id) % {args.fact_shards} = {shard}"
                    )
                    result = publish_table(
                        client=client,
                        catalog=catalog,
                        table_name="fact_trip",
                        location=f"s3://{args.bucket}/{stage_prefix}/fact_trip",
                        partition_column="source_month",
                        batch_size=args.batch_size,
                        replace=False,
                        allow_existing=chunk_number > 0,
                        identifier=f"{stage_namespace}.fact_trip",
                        query=(
                            f"SELECT * FROM gold.fact_trip WHERE source_month = '{month}'"
                            f"{shard_filter}"
                        ),
                    )
                    fact_results.append(result)
                    month_rows += result["row_count"]
                    chunk_number += 1
                    print(
                        f"GOLD_FACT_SHARD_DONE {month} shard={shard + 1}/{args.fact_shards} "
                        f"rows={result['row_count']}",
                        flush=True,
                    )
                print(f"GOLD_FACT_MONTH_DONE {month} rows={month_rows}", flush=True)
            results.append(
                {
                    "table": "gold.fact_trip",
                    "location": f"s3://{args.bucket}/{stage_prefix}/fact_trip",
                    "row_count": sum(item["row_count"] for item in fact_results),
                    "batches": sum(item["batches"] for item in fact_results),
                    "snapshot_id": fact_results[-1]["snapshot_id"],
                    "storage": "minio_iceberg",
                }
            )
        expected_tables = sorted(PHYSICAL_GOLD_TABLES)
        actual_tables = sorted(item["table"].split(".", 1)[1] for item in results)
        if actual_tables != expected_tables:
            raise RuntimeError(f"Incomplete staged Gold release: expected={expected_tables}, actual={actual_tables}")
        fact_rows = next(item["row_count"] for item in results if item["table"] == "gold.fact_trip")
        if fact_rows <= 0:
            raise RuntimeError("Staged Gold fact_trip is empty")
        backup_tables = promote_release(
            catalog,
            stage_namespace,
            backup_namespace,
            PHYSICAL_GOLD_TABLES,
        )
        promoted = True
        print(
            f"GOLD_RELEASE_PROMOTED run_id={run_id} backup_namespace={backup_namespace} "+
            f"tables={len(PHYSICAL_GOLD_TABLES)}",
            flush=True,
        )
    except Exception as error:
        if not promoted:
            cleanup_staged_release(catalog, s3, args.bucket, stage_namespace, stage_prefix)
        failure_event = {
            "run_id": run_id,
            "task_name": "publish_gold_iceberg",
            "status": "failed",
            "event_ts_utc": utc_iso(),
            "duration_seconds": round(time.monotonic() - audit_started, 3),
            "error": sanitize_error(error),
            "cleanup_status": "completed" if not promoted else "not_required_after_promotion",
            "details": {"stage_namespace": stage_namespace, "stage_prefix": stage_prefix},
        }
        append_local_event(failure_event)
        try:
            upload_event(failure_event)
        except Exception:
            pass
        raise
    finally:
        client.close()

    payload = {
        "layer": "gold",
        "run_id": run_id,
        "storage": "MinIO Apache Iceberg",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "backup_namespace": backup_namespace if backup_tables else None,
        "backup_tables": backup_tables,
        "physical_tables": results,
        "logical_views": [
            {
                "table": f"gold.{name}",
                "source_table": "gold.fact_trip",
                "storage": "ClickHouse external view over MinIO Iceberg",
            }
            for name in LOGICAL_GOLD_VIEWS
        ],
    }
    manifest_path = Path(args.manifest_path).expanduser()
    if not manifest_path.is_absolute():
        manifest_path = PROJECT_ROOT / manifest_path
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    release_manifest = publish_release_manifest(s3, args.bucket, payload)
    print(f"GOLD_ICEBERG_MANIFEST={manifest_path}")
    print(f"GOLD_RELEASE_MANIFEST={release_manifest}")
    print(f"GOLD_ICEBERG_TABLES={len(results)}")
    print(f"GOLD_ICEBERG_FACT_ROWS={next(x['row_count'] for x in results if x['table'] == 'gold.fact_trip')}")
    success_event = {
        "run_id": run_id,
        "task_name": "publish_gold_iceberg",
        "status": "succeeded",
        "event_ts_utc": utc_iso(),
        "duration_seconds": round(time.monotonic() - audit_started, 3),
        "details": {
            "tables": len(results),
            "fact_rows": next(x["row_count"] for x in results if x["table"] == "gold.fact_trip"),
            "backup_namespace": backup_namespace if backup_tables else None,
        },
    }
    append_local_event(success_event)
    try:
        upload_event(success_event)
    except Exception:
        pass
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"ERROR: {type(exc).__name__}: {exc}", file=sys.stderr)
        raise SystemExit(1)
