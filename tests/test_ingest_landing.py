from pathlib import Path

import pytest
from botocore.exceptions import ClientError

from ingestion.python.ingest_landing import discover_sources, process_file, sha256_file


def make_sources(tmp_path: Path, year: str = "2024") -> Path:
    for month in range(1, 13):
        (tmp_path / f"yellow_tripdata_{year}-{month:02d}.parquet").write_bytes(
            f"month-{month}".encode("ascii")
        )
    (tmp_path / "taxi_zone_lookup.csv").write_text("LocationID,Borough\n1,Manhattan\n", encoding="utf-8")
    return tmp_path


def test_discover_sources_requires_exact_year_and_lookup(tmp_path: Path):
    files = discover_sources(make_sources(tmp_path), "2024")
    assert len(files) == 13
    assert files[0][0] == "2024-01"
    assert files[-1][0] == "lookup"


def test_discover_sources_reports_missing_month(tmp_path: Path):
    make_sources(tmp_path)
    (tmp_path / "yellow_tripdata_2024-07.parquet").unlink()
    with pytest.raises(FileNotFoundError, match="2024-07"):
        discover_sources(tmp_path, "2024")


def test_sha256_is_stable(tmp_path: Path):
    path = tmp_path / "sample.txt"
    path.write_bytes(b"hello")
    assert sha256_file(path) == "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"


class FakeS3:
    def __init__(self):
        self.objects = {}
        self.operations = []

    def head_object(self, Bucket, Key):
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
        return self.objects[Key]

    def upload_file(self, filename, Bucket, Key, ExtraArgs):
        payload = Path(filename).read_bytes()
        self.operations.append(("upload_file", Key))
        self.objects[Key] = {
            "ContentLength": len(payload),
            "Metadata": {key.lower(): value for key, value in ExtraArgs["Metadata"].items()},
        }

def test_ingestion_uploads_directly_to_bronze(tmp_path: Path):
    path = tmp_path / "yellow_tripdata_2024-01.parquet"
    path.write_bytes(b"sample")
    fake = FakeS3()

    record = process_file(
        s3=fake,
        bucket="lakehouse",
        bronze_prefix="bronze/nyc_tlc",
        source_month="2024-01",
        path=path,
        source_type="parquet",
        run_id="test-run",
        ingestion_ts="2026-01-01T00:00:00Z",
        dry_run=False,
        force=False,
    )

    assert record["status"] == "uploaded"
    assert record["bronze_status"] == "uploaded"
    assert fake.operations == [
        ("upload_file", "bronze/nyc_tlc/yellow_tripdata_2024-01.parquet"),
    ]

    second = process_file(
        s3=fake,
        bucket="lakehouse",
        bronze_prefix="bronze/nyc_tlc",
        source_month="2024-01",
        path=path,
        source_type="parquet",
        run_id="test-run-2",
        ingestion_ts="2026-01-01T00:00:00Z",
        dry_run=False,
        force=False,
    )
    assert second["status"] == "skipped_existing"
    assert len(fake.operations) == 1
