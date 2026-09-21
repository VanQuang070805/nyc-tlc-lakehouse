"""Fail fast when Gold tables do not meet basic row-count and key checks."""

from __future__ import annotations

import json
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
ARTIFACT_DIR = Path("/opt/airflow/artifacts") if Path("/opt/airflow/artifacts").exists() else ROOT / "artifacts"
DATABASE = ARTIFACT_DIR / "olist.duckdb"
CHECKS = {
    "dim_date": "date_key",
    "dim_customer": "customer_key",
    "dim_seller": "seller_key",
    "dim_product": "product_key",
    "fact_order_item": "order_item_key",
}


def main() -> None:
    if not DATABASE.exists():
        raise FileNotFoundError("Gold database is missing. Run dbt build first.")
    connection = duckdb.connect(str(DATABASE), read_only=True)
    results = {}
    try:
        for table, key in CHECKS.items():
            rows, null_keys, duplicate_keys = connection.execute(
                f"""
                SELECT count(*), count(*) FILTER (WHERE {key} IS NULL),
                       count(*) - count(DISTINCT {key})
                FROM {table}
                """
            ).fetchone()
            results[table] = {"rows": rows, "null_keys": null_keys, "duplicate_keys": duplicate_keys}
            if rows == 0 or null_keys or duplicate_keys:
                raise ValueError(f"Gold check failed for {table}: {results[table]}")
            print(f"Validated {table:22}: {rows:>9,} rows, unique {key}")
    finally:
        connection.close()
    (ARTIFACT_DIR / "gold_validation_report.json").write_text(json.dumps(results, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
