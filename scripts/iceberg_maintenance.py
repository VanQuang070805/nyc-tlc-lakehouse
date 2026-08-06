"""Safe Apache Iceberg snapshot expiration and orphan-data cleanup.

The command is read-only unless ``--confirm`` is supplied. It never scans or
deletes the immutable ``bronze/nyc_tlc`` raw prefix. Orphan deletion is limited
to a table's own ``data/`` directory after snapshot expiration.
"""

from __future__ import annotations

import argparse
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from ingestion.python.ingest_landing import make_s3_client  # noqa: E402
from processing.silver.build_silver import load_iceberg_catalog  # noqa: E402


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Maintain Iceberg snapshots and orphan data safely")
    parser.add_argument("--table", action="append", dest="tables", help="Table identifier; repeat as needed")
    parser.add_argument("--expire-days", type=int, default=7)
    parser.add_argument("--remove-orphan-data", action="store_true")
    parser.add_argument("--confirm", action="store_true", help="Apply changes; default is dry-run")
    return parser.parse_args()


def table_location_parts(location: str) -> tuple[str, str]:
    parsed = urlparse(location)
    if parsed.scheme != "s3" or not parsed.netloc:
        raise ValueError(f"Only s3:// Iceberg locations are supported: {location}")
    return parsed.netloc, parsed.path.strip("/")


def referenced_data_files(table: Any) -> set[str]:
    if table.current_snapshot() is None:
        return set()
    return {str(row["file_path"]) for row in table.inspect.files().to_pylist()}


def list_data_objects(s3: Any, bucket: str, table_prefix: str) -> list[dict[str, Any]]:
    data_prefix = f"{table_prefix.rstrip('/')}/data/"
    paginator = s3.get_paginator("list_objects_v2")
    objects: list[dict[str, Any]] = []
    for page in paginator.paginate(Bucket=bucket, Prefix=data_prefix):
        objects.extend(page.get("Contents", []))
    return objects


def maintain_table(
    catalog: Any,
    s3: Any,
    identifier: str,
    expire_days: int,
    remove_orphans: bool,
    confirm: bool,
) -> dict[str, Any]:
    table = catalog.load_table(identifier)
    bucket, table_prefix = table_location_parts(table.location())
    cutoff = datetime.now(timezone.utc) - timedelta(days=expire_days)
    current_snapshot_id = table.current_snapshot().snapshot_id if table.current_snapshot() else None
    expirable = [
        snapshot.snapshot_id
        for snapshot in table.snapshots()
        if snapshot.snapshot_id != current_snapshot_id
        and datetime.fromtimestamp(snapshot.timestamp_ms / 1000, tz=timezone.utc) < cutoff
    ]
    print(
        f"ICEBERG_MAINTENANCE table={identifier} snapshots_to_expire={len(expirable)} "
        f"mode={'APPLY' if confirm else 'DRY_RUN'}"
    )
    if confirm and expirable:
        table.maintenance.expire_snapshots().by_ids(expirable).commit()
        table.refresh()

    orphan_keys: list[str] = []
    orphan_bytes = 0
    if remove_orphans:
        referenced = referenced_data_files(table)
        for item in list_data_objects(s3, bucket, table_prefix):
            key = str(item["Key"])
            uri = f"s3://{bucket}/{key}"
            if uri not in referenced:
                orphan_keys.append(key)
                orphan_bytes += int(item.get("Size", 0))
        print(
            f"ICEBERG_ORPHANS table={identifier} objects={len(orphan_keys)} "
            f"bytes={orphan_bytes}"
        )
        if confirm:
            for start in range(0, len(orphan_keys), 1000):
                batch = orphan_keys[start : start + 1000]
                if batch:
                    s3.delete_objects(
                        Bucket=bucket,
                        Delete={"Objects": [{"Key": key} for key in batch], "Quiet": True},
                    )
    return {
        "table": identifier,
        "expired_snapshots": len(expirable) if confirm else 0,
        "orphan_objects": len(orphan_keys),
        "orphan_bytes": orphan_bytes,
    }


def main() -> int:
    load_dotenv(PROJECT_ROOT / ".env")
    args = parse_args()
    if args.expire_days < 1:
        raise SystemExit("--expire-days must be at least 1")
    catalog = load_iceberg_catalog()
    tables = args.tables or [
        ".".join(identifier)
        for namespace in ("silver", "gold")
        for identifier in catalog.list_tables(namespace)
    ]
    # Bronze tables may reference immutable raw files outside their table
    # location. They are intentionally excluded from automatic maintenance.
    s3 = make_s3_client()
    results = [
        maintain_table(
            catalog,
            s3,
            identifier,
            args.expire_days,
            args.remove_orphan_data,
            args.confirm,
        )
        for identifier in sorted(set(tables))
    ]
    print(
        f"ICEBERG_MAINTENANCE_GATE=PASS tables={len(results)} "
        f"mode={'APPLY' if args.confirm else 'DRY_RUN'}"
    )
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"ICEBERG_MAINTENANCE_GATE=FAIL error={type(exc).__name__}: {exc}", file=sys.stderr)
        raise SystemExit(1)
