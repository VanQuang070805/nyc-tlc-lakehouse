"""Materialise Bronze, Silver and Gold datasets as Apache Iceberg tables.

DuckDB attaches to the local Iceberg REST catalog. MinIO remains the physical
object store; Iceberg records table metadata and snapshots in that store.
"""

from __future__ import annotations

import os
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
SOURCE_DIR = Path("/opt/airflow/src") if Path("/opt/airflow/src").exists() else ROOT / "src"
ARTIFACT_DIR = Path("/opt/airflow/artifacts") if Path("/opt/airflow/artifacts").exists() else ROOT / "artifacts"

RAW_FILES = {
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
GOLD_TABLES = ["dim_date", "dim_customer", "dim_seller", "dim_product", "fact_order_item"]
SILVER_TIMESTAMP_COLUMNS = {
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
GOLD_TIMESTAMP_COLUMNS = {
    "dim_date": ["created_at", "updated_at"],
    "dim_customer": ["created_at", "updated_at"],
    "fact_order_item": ["shipping_limit_date"],
}


def quoted_path(path: Path) -> str:
    return path.as_posix().replace("'", "''")


def create_from_query(connection: duckdb.DuckDBPyConnection, layer: str, table: str, query: str) -> None:
    qualified = f"olist_catalog.{layer}.{table}"
    exists = connection.execute(
        """
        SELECT count(*)
        FROM information_schema.tables
        WHERE table_catalog = 'olist_catalog' AND table_schema = ? AND table_name = ?
        """,
        [layer, table],
    ).fetchone()[0]
    if exists:
        # Full refresh for this small educational dataset. DELETE and INSERT
        # preserve Iceberg table history as snapshots instead of dropping it.
        connection.execute(f"DELETE FROM {qualified}")
        connection.execute(f"INSERT INTO {qualified} {query}")
    else:
        connection.execute(f"CREATE TABLE {qualified} AS {query}")
    count = connection.execute(f"SELECT count(*) FROM {qualified}").fetchone()[0]
    print(f"Iceberg {layer}.{table:22}: {count:>9,} rows")


def cast_timestamps(query: str, columns: list[str]) -> str:
    """Iceberg format v2 accepts microsecond timestamps, not Parquet ns."""
    if not columns:
        return query
    replacements = ", ".join(f"CAST({column} AS TIMESTAMP) AS {column}" for column in columns)
    return f"SELECT * REPLACE ({replacements}) FROM ({query})"


def main() -> None:
    connection = duckdb.connect()
    try:
        connection.execute("INSTALL httpfs")
        connection.execute("LOAD httpfs")
        connection.execute("INSTALL iceberg")
        connection.execute("LOAD iceberg")
        connection.execute(
            f"""
            CREATE OR REPLACE SECRET minio_secret (
                TYPE s3,
                KEY_ID '{os.environ["MINIO_ROOT_USER"]}',
                SECRET '{os.environ["MINIO_ROOT_PASSWORD"]}',
                ENDPOINT 'minio:9000',
                URL_STYLE 'path',
                USE_SSL false
            )
            """
        )
        connection.execute(
            f"""
            ATTACH 'warehouse' AS olist_catalog (
                TYPE iceberg,
                ENDPOINT '{os.getenv("ICEBERG_REST_ENDPOINT", "http://iceberg-rest:8181")}',
                AUTHORIZATION_TYPE 'none',
                ACCESS_DELEGATION_MODE 'none',
                STAGE_CREATE_TABLES false,
                DISABLE_MULTI_TABLE_COMMIT true
            )
            """
        )
        for layer in ["bronze", "silver", "gold"]:
            connection.execute(f"CREATE SCHEMA IF NOT EXISTS olist_catalog.{layer}")

        for table, filename in RAW_FILES.items():
            path = quoted_path(SOURCE_DIR / filename)
            create_from_query(connection, "bronze", table, f"SELECT * FROM read_csv_auto('{path}')")

        for table in RAW_FILES:
            path = quoted_path(ARTIFACT_DIR / "silver" / f"{table}.parquet")
            query = cast_timestamps(
                f"SELECT * FROM read_parquet('{path}')", SILVER_TIMESTAMP_COLUMNS.get(table, [])
            )
            create_from_query(connection, "silver", table, query)

        database = quoted_path(ARTIFACT_DIR / "olist.duckdb")
        connection.execute(f"ATTACH '{database}' AS gold_source (READ_ONLY)")
        for table in GOLD_TABLES:
            query = cast_timestamps(
                f"SELECT * FROM gold_source.main.{table}", GOLD_TIMESTAMP_COLUMNS.get(table, [])
            )
            create_from_query(connection, "gold", table, query)
    finally:
        connection.close()


if __name__ == "__main__":
    main()
