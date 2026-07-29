from pathlib import Path

import pytest

from scripts.ingest_landing import discover_sources, sha256_file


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
