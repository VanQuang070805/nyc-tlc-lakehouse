"""Build the Olist Silver layer from immutable CSV source files.

The script writes an audit report before changing data, then applies only the
agreed Silver rules: blank text -> NULL, date parsing, city/state
standardisation, exact-duplicate removal, critical-key validation and a
canonical geolocation row per ZIP prefix.
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
SOURCE_DIR = Path("/opt/airflow/src") if Path("/opt/airflow/src").exists() else ROOT / "src"
ARTIFACT_DIR = Path("/opt/airflow/artifacts") if Path("/opt/airflow/artifacts").exists() else ROOT / "artifacts"
SILVER_DIR = ARTIFACT_DIR / "silver"

FILES = {
    "customers": "olist_customers_dataset.csv",
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "payments": "olist_order_payments_dataset.csv",
    "reviews": "olist_order_reviews_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}

DATE_COLUMNS = {
    "orders": [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ],
    "order_items": ["shipping_limit_date"],
    "reviews": ["review_creation_date", "review_answer_timestamp"],
}

CRITICAL_KEYS = {
    "customers": ["customer_id", "customer_unique_id"],
    "orders": ["order_id", "customer_id"],
    "order_items": ["order_id", "order_item_id", "product_id", "seller_id"],
    "products": ["product_id"],
    "sellers": ["seller_id"],
    "payments": ["order_id", "payment_sequential"],
    "reviews": ["review_id", "order_id"],
    "geolocation": ["geolocation_zip_code_prefix"],
    "category_translation": ["product_category_name"],
}


def null_counts(frame: pd.DataFrame) -> dict[str, int]:
    """Return only columns with at least one null so the report stays readable."""
    counts = frame.isna().sum()
    return {column: int(count) for column, count in counts.items() if count > 0}


def clean_text_values(frame: pd.DataFrame) -> pd.DataFrame:
    text_columns = frame.select_dtypes(include="object").columns
    for column in text_columns:
        frame[column] = frame[column].str.strip().replace("", pd.NA)
    return frame


def standardise_location(frame: pd.DataFrame) -> pd.DataFrame:
    for column in ["customer_city", "seller_city", "geolocation_city"]:
        if column in frame:
            frame[column] = frame[column].str.title()
    for column in ["customer_state", "seller_state", "geolocation_state"]:
        if column in frame:
            frame[column] = frame[column].str.upper()
    return frame


def canonical_geolocation(frame: pd.DataFrame) -> pd.DataFrame:
    """Keep the most frequent coordinate/city/state per ZIP prefix.

    A deterministic original-row sequence resolves frequency ties. This avoids
    a many-to-many customer/seller join later in Gold.
    """
    frame = frame.reset_index(names="_source_row")
    columns = [
        "geolocation_zip_code_prefix",
        "geolocation_lat",
        "geolocation_lng",
        "geolocation_city",
        "geolocation_state",
    ]
    frequencies = (
        frame.groupby(columns, dropna=False, as_index=False)
        .agg(frequency=("_source_row", "size"), first_row=("_source_row", "min"))
        .sort_values(
            ["geolocation_zip_code_prefix", "frequency", "first_row"],
            ascending=[True, False, True],
            kind="stable",
        )
    )
    return (
        frequencies.drop_duplicates("geolocation_zip_code_prefix", keep="first")
        .drop(columns=["frequency", "first_row"])
        .reset_index(drop=True)
    )


def audit_frame(name: str, frame: pd.DataFrame) -> dict[str, object]:
    return {
        "rows": int(len(frame)),
        "columns": list(frame.columns),
        "null_counts": null_counts(frame),
        "exact_duplicate_rows": int(frame.duplicated().sum()),
        "missing_critical_key_rows": int(frame[CRITICAL_KEYS[name]].isna().any(axis=1).sum()),
    }


def main() -> None:
    SILVER_DIR.mkdir(parents=True, exist_ok=True)
    ARTIFACT_DIR.mkdir(parents=True, exist_ok=True)
    report: dict[str, dict[str, object]] = {"before": {}, "after": {}}

    for name, filename in FILES.items():
        path = SOURCE_DIR / filename
        if not path.exists():
            raise FileNotFoundError(f"Missing required source file: {path}")

        frame = pd.read_csv(path, keep_default_na=True, na_values=["", " "])
        report["before"][name] = audit_frame(name, frame)

        frame = clean_text_values(frame)
        frame = standardise_location(frame)
        frame = frame.drop_duplicates().copy()

        for column in DATE_COLUMNS.get(name, []):
            frame[column] = pd.to_datetime(frame[column], errors="coerce")

        frame = frame.dropna(subset=CRITICAL_KEYS[name]).copy()
        if name == "geolocation":
            frame = canonical_geolocation(frame)

        report["after"][name] = audit_frame(name, frame)
        output = SILVER_DIR / f"{name}.parquet"
        frame.to_parquet(output, index=False)
        print(f"Silver {name:22}: {len(frame):>9,} rows -> {output}")

    report_path = ARTIFACT_DIR / "silver_quality_report.json"
    report_path.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    print(f"Quality report written: {report_path}")


if __name__ == "__main__":
    main()
