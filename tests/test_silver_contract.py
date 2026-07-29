from pathlib import Path

import pyarrow as pa

from src.silver.build_silver import SOURCE_TO_SILVER, canonicalize


def test_canonicalize_adds_technical_columns():
    raw = pa.table(
        {
            "VendorID": [1],
            "tpep_pickup_datetime": [pa.scalar("2024-01-01")],
            "tpep_dropoff_datetime": [pa.scalar("2024-01-01")],
            "passenger_count": [1],
            "trip_distance": [1.2],
            "RatecodeID": [1],
            "store_and_fwd_flag": ["N"],
            "PULocationID": [1],
            "DOLocationID": [2],
            "payment_type": [1],
            "fare_amount": [10.0],
            "extra": [0.0],
            "mta_tax": [0.5],
            "tip_amount": [1.0],
            "tolls_amount": [0.0],
            "improvement_surcharge": [0.3],
            "total_amount": [11.8],
            "congestion_surcharge": [0.0],
            "Airport_fee": [0.0],
        }
    )
    result = canonicalize(raw, "2024-01", "sample.parquet", "run-1", "abc")
    assert result.num_rows == 1
    assert result.column_names[:5] == ["source_month", "source_file", "pipeline_run_id", "ingestion_ts", "source_checksum"]
    assert result.column_names[-1] == "airport_fee"
