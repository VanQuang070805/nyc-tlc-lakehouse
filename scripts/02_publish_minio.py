"""Publish Bronze, Silver and Gold project outputs to MinIO object storage."""

from __future__ import annotations

import argparse
import os
from pathlib import Path

import boto3
import duckdb
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[1]
SOURCE_DIR = Path("/opt/airflow/src") if Path("/opt/airflow/src").exists() else ROOT / "src"
ARTIFACT_DIR = Path("/opt/airflow/artifacts") if Path("/opt/airflow/artifacts").exists() else ROOT / "artifacts"
BUCKET = "warehouse"
GOLD_TABLES = ["dim_date", "dim_customer", "dim_seller", "dim_product", "fact_order_item"]


def minio_client():
    endpoint = os.getenv(
        "MINIO_ENDPOINT", "http://minio:9000" if Path("/opt/airflow").exists() else "http://localhost:9000"
    )
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=os.environ["MINIO_ROOT_USER"],
        aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
        config=Config(s3={"addressing_style": "path"}),
        region_name="us-east-1",
    )


def upload_tree(client, directory: Path, prefix: str) -> None:
    for path in sorted(directory.rglob("*")):
        if path.is_file():
            key = f"{prefix}/{path.relative_to(directory).as_posix()}"
            client.upload_file(str(path), BUCKET, key)
            print(f"Uploaded s3://{BUCKET}/{key}")


def export_gold() -> Path:
    database = ARTIFACT_DIR / "olist.duckdb"
    if not database.exists():
        raise FileNotFoundError("Gold database is missing. Run dbt build first.")
    gold_dir = ARTIFACT_DIR / "gold"
    gold_dir.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect(str(database), read_only=True)
    try:
        for table in GOLD_TABLES:
            output = gold_dir / f"{table}.parquet"
            connection.execute(f"COPY {table} TO '{output.as_posix()}' (FORMAT PARQUET)")
            print(f"Exported Gold {table} -> {output}")
    finally:
        connection.close()
    return gold_dir


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--layer", choices=["bronze", "silver", "gold", "all"], default="all")
    args = parser.parse_args()
    client = minio_client()
    client.head_bucket(Bucket=BUCKET)

    if args.layer in {"bronze", "all"}:
        upload_tree(client, SOURCE_DIR, "bronze/raw")
    if args.layer in {"silver", "all"}:
        upload_tree(client, ARTIFACT_DIR / "silver", "silver")
    if args.layer in {"gold", "all"}:
        upload_tree(client, export_gold(), "gold")


if __name__ == "__main__":
    main()
