"""Run lightweight completeness, validity and reconciliation checks on Silver."""

from __future__ import annotations

import argparse
import csv
import json
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.dataset as ds
from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parents[2]
REQUIRED = {
    "source_month",
    "source_file",
    "pipeline_run_id",
    "ingestion_ts",
    "source_checksum",
    "pickup_datetime",
    "dropoff_datetime",
    "pu_location_id",
    "do_location_id",
    "trip_distance",
    "fare_amount",
    "total_amount",
}


def parse_args():
    parser = argparse.ArgumentParser(description="Run DQ and reconciliation on Silver Parquet")
    parser.add_argument("--silver-dir", default=str(PROJECT_ROOT / "data" / "silver" / "latest"))
    parser.add_argument("--report", default=str(PROJECT_ROOT / "data" / "metadata" / "dq_report.json"))
    parser.add_argument("--max-null-rate", type=float, default=0.01)
    parser.add_argument("--max-negative-fare-rate", type=float, default=0.03)
    parser.add_argument("--max-negative-total-rate", type=float, default=0.03)
    parser.add_argument("--max-reversed-time-rate", type=float, default=0.001)
    return parser.parse_args()


def count_filter(dataset, expression) -> int:
    return dataset.count_rows(filter=expression)


def main() -> int:
    load_dotenv(PROJECT_ROOT / ".env")
    args = parse_args()
    silver_dir = Path(args.silver_dir).resolve()
    files = sorted(silver_dir.glob("yellow_trips_*.parquet"))
    if not files:
        raise SystemExit(f"No Silver Parquet files found in {silver_dir}")
    dataset = ds.dataset(files, format="parquet")
    columns = set(dataset.schema.names)
    months = sorted({path.stem.replace("yellow_trips_", "") for path in files})
    total_rows = dataset.count_rows()
    checks = []

    checks.append({"name": "expected_month_count", "actual": len(months), "expected": 12, "passed": len(months) == 12})
    missing_columns = sorted(REQUIRED - columns)
    checks.append({"name": "required_columns", "actual": missing_columns, "expected": [], "passed": not missing_columns})
    if not missing_columns:
        pickup_nulls = count_filter(dataset, ds.field("pickup_datetime").is_null())
        dropoff_nulls = count_filter(dataset, ds.field("dropoff_datetime").is_null())
        negative_distance = count_filter(dataset, ds.field("trip_distance") < 0)
        negative_fare = count_filter(dataset, ds.field("fare_amount") < 0)
        negative_total = count_filter(dataset, ds.field("total_amount") < 0)
        reversed_times = count_filter(dataset, ds.field("pickup_datetime") > ds.field("dropoff_datetime"))
        fare_rate = negative_fare / max(total_rows, 1)
        total_rate = negative_total / max(total_rows, 1)
        reversed_rate = reversed_times / max(total_rows, 1)
        checks.extend([
            {"name": "pickup_null_rate", "actual": pickup_nulls / max(total_rows, 1), "expected_max": args.max_null_rate, "passed": pickup_nulls / max(total_rows, 1) <= args.max_null_rate},
            {"name": "dropoff_null_rate", "actual": dropoff_nulls / max(total_rows, 1), "expected_max": args.max_null_rate, "passed": dropoff_nulls / max(total_rows, 1) <= args.max_null_rate},
            {"name": "negative_trip_distance", "actual": negative_distance, "expected": 0, "passed": negative_distance == 0},
            {"name": "negative_fare_amount_rate", "actual": fare_rate, "actual_rows": negative_fare, "expected_max": args.max_negative_fare_rate, "passed": fare_rate <= args.max_negative_fare_rate},
            {"name": "negative_total_amount_rate", "actual": total_rate, "actual_rows": negative_total, "expected_max": args.max_negative_total_rate, "passed": total_rate <= args.max_negative_total_rate},
            {"name": "reversed_pickup_dropoff_rate", "actual": reversed_rate, "actual_rows": reversed_times, "expected_max": args.max_reversed_time_rate, "passed": reversed_rate <= args.max_reversed_time_rate},
        ])

    report = {
        "run_ts_utc": datetime.now(timezone.utc).isoformat(),
        "silver_dir": str(silver_dir),
        "files": [path.name for path in files],
        "months": months,
        "total_rows": total_rows,
        "checks": checks,
        "passed": all(check["passed"] for check in checks),
    }
    report_path = Path(args.report).resolve()
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    print(json.dumps(report, indent=2, default=str))
    print(f"REPORT={report_path}")
    print(f"DQ_GATE={'PASS' if report['passed'] else 'FAIL'}")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
