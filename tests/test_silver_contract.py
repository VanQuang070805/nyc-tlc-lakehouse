from pathlib import Path

import pyarrow as pa

from processing.silver.build_silver import SOURCE_TO_SILVER, canonicalize


def test_canonicalize_adds_technical_columns():
    raw = pa.table(
        {
            "VendorID": [1],
            "tpep_pickup_datetime": [pa.scalar("2024-01-01")],
            "tpep_dropoff_datetime": [pa.scalar("2024-01-01 00:01:00")],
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
    result = canonicalize(
        pa.concat_tables([raw, raw]),
        "2024-01",
        "sample.parquet",
        "run-1",
        "abc",
        outlier_rules={
            "passenger_count": [1, 10],
            "trip_distance": [0.000001, 200],
        },
        temporal_rule={
            "pickup_column": "pickup_datetime",
            "dropoff_column": "dropoff_datetime",
            "require_pickup_before_dropoff": True,
        },
        non_negative_columns=["fare_amount", "total_amount"],
    )
    assert result.num_rows == 1
    assert result.column_names[:5] == ["source_month", "source_file", "pipeline_run_id", "ingestion_ts", "source_checksum"]
    assert result.column_names[-1] == "congestion_surcharge"
    assert "airport_fee" not in result.column_names
    assert "ehail_fee" not in result.column_names
    assert "store_and_fwd_flag" not in result.column_names
    assert result["payment_type"].type == pa.int64()


def test_canonicalize_removes_non_positive_and_reversed_rows():
    raw = pa.table(
        {
            "VendorID": [1, 1, 1],
            "tpep_pickup_datetime": ["2024-01-01", "2024-01-01", "2024-01-01"],
            "tpep_dropoff_datetime": ["2024-01-01", "2023-12-31", "2024-01-01"],
            "passenger_count": [1, 0, 1],
            "trip_distance": [1.2, 1.2, 0.0],
            "RatecodeID": [1, 1, 1],
            "store_and_fwd_flag": ["N", "N", "N"],
            "PULocationID": [1, 1, 1],
            "DOLocationID": [2, 2, 2],
            "payment_type": [1, 1, 1],
            "fare_amount": [10.0, 10.0, 10.0],
            "extra": [0.0, 0.0, 0.0],
            "mta_tax": [0.5, 0.5, 0.5],
            "tip_amount": [1.0, 1.0, 1.0],
            "tolls_amount": [0.0, 0.0, 0.0],
            "improvement_surcharge": [0.3, 0.3, 0.3],
            "total_amount": [11.8, 11.8, 11.8],
            "congestion_surcharge": [0.0, 0.0, 0.0],
            "Airport_fee": [0.0, 0.0, 0.0],
        }
    )
    result = canonicalize(
        raw,
        "2024-01",
        "sample.parquet",
        "run-1",
        "abc",
        drop_source_columns=["store_and_fwd_flag", "Airport_fee"],
        required_not_null_columns=["passenger_count", "pickup_datetime", "dropoff_datetime"],
        outlier_rules={
            "passenger_count": [1, 10],
            "trip_distance": [0.000001, 200],
        },
        temporal_rule={
            "pickup_column": "pickup_datetime",
            "dropoff_column": "dropoff_datetime",
            "require_pickup_before_dropoff": True,
        },
        non_negative_columns=["fare_amount", "total_amount"],
    )
    assert result.num_rows == 0
