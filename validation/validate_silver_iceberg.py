"""Validate the released Silver Iceberg table through ClickHouse views."""

from __future__ import annotations

import csv
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import clickhouse_connect
import yaml
from dotenv import load_dotenv
from pyiceberg.exceptions import NoSuchTableError

PROJECT_ROOT = Path(__file__).resolve().parents[1]

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from processing.silver.build_silver import load_iceberg_catalog  # noqa: E402


def check_silver_snapshot() -> bool:
    try:
        table = load_iceberg_catalog().load_table("silver.tlc_trips")
    except (NoSuchTableError, OSError, RuntimeError) as error:
        print(f"ICEBERG_GATE=FAIL table=silver.tlc_trips error={type(error).__name__}: {error}")
        return False
    snapshot = table.current_snapshot()
    if snapshot is None:
        print("ICEBERG_GATE=FAIL table=silver.tlc_trips has no current snapshot")
        return False
    print(f"ICEBERG_GATE=PASS table=silver.tlc_trips snapshot={snapshot.snapshot_id}")
    return True


def main() -> int:
    load_dotenv(PROJECT_ROOT / ".env")
    if not check_silver_snapshot():
        return 1
    config = yaml.safe_load((PROJECT_ROOT / "config" / "data_quality.yml").read_text(encoding="utf-8"))
    thresholds = config["silver"]["thresholds"]
    manifest_path = PROJECT_ROOT / "data" / "silver" / "latest" / "silver_manifest.csv"
    with manifest_path.open("r", encoding="utf-8", newline="") as handle:
        manifest_rows = list(csv.DictReader(handle))
    expected = {
        row["source_month"]: int(row["silver_rows"])
        for row in manifest_rows
        if row["status"] == "succeeded"
    }

    client = clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        port=int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER", "default"),
        password=os.getenv("CLICKHOUSE_PASSWORD", ""),
    )
    month_rows = dict(
        client.query(
            "SELECT source_month,count() FROM silver.tlc_trips GROUP BY source_month ORDER BY source_month"
        ).result_rows
    )
    values = client.query(
        """
        SELECT count(),
          countIf(pickup_datetime IS NULL OR dropoff_datetime IS NULL),
          countIf(vendor_id IS NULL OR rate_code_id IS NULL OR payment_type IS NULL),
          countIf(pu_location_id IS NULL OR do_location_id IS NULL),
          countIf(trip_distance <= 0), countIf(fare_amount < 0), countIf(total_amount < 0),
          countIf(dropoff_datetime <= pickup_datetime)
        FROM silver.tlc_trips SETTINGS max_threads=2
        """
    ).first_row
    (
        total_rows, null_datetimes, null_codes, null_locations,
        non_positive_distance, negative_fare, negative_total, reversed_time,
    ) = map(int, values)
    checks = {
        "month_reconciliation": month_rows == expected and len(expected) == 12,
        "total_reconciliation": total_rows == sum(expected.values()),
        "required_nulls": null_datetimes + null_codes + null_locations == 0,
        "positive_distance": non_positive_distance == 0,
        "negative_fare_rate": negative_fare / max(total_rows, 1) <= float(thresholds["max_negative_fare_rate"]),
        "negative_total_rate": negative_total / max(total_rows, 1) <= float(thresholds["max_negative_total_rate"]),
        "reversed_time_rate": reversed_time / max(total_rows, 1) <= float(thresholds["max_reversed_time_rate"]),
    }
    payload = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "table": "silver.tlc_trips",
        "storage": "MinIO Apache Iceberg",
        "total_rows": total_rows,
        "expected_month_rows": expected,
        "actual_month_rows": month_rows,
        "metrics": {
            "negative_fare": negative_fare,
            "negative_total": negative_total,
            "non_positive_distance": non_positive_distance,
            "reversed_time": reversed_time,
        },
        "checks": checks,
        "passed": all(checks.values()),
    }
    report_path = PROJECT_ROOT / "data" / "metadata" / "dq_report.json"
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"SILVER_ICEBERG_DQ={'PASS' if payload['passed'] else 'FAIL'} rows={total_rows}")
    print(f"DQ_REPORT={report_path}")
    return 0 if payload["passed"] else 1


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as error:
        print(f"SILVER_ICEBERG_DQ=FAIL error={type(error).__name__}: {error}", file=sys.stderr)
        raise SystemExit(1)
