# Data contract

## Scope

The expected source package contains exactly 12 Yellow Taxi Parquet files
covering one calendar year and one `taxi_zone_lookup.csv` (or
`taxi_zone.csv`) reference file. Each Parquet filename exposes a `YYYY-MM`
value, for example `yellow_tripdata_2024-01.parquet`.

## Ingestion contract

Python ingestion preserves each source file byte-for-byte in Bronze. The object
key is `bronze/nyc_tlc/<source_file>`. It must not silently convert Parquet to
CSV or load a raw file directly into ClickHouse.

After checksum verification, each raw Parquet is registered in a Bronze
Iceberg table and file-level metadata is appended to `bronze.source_files`.
Registration does not rename, cast, filter or deduplicate raw trip columns.

A rerun with the same source checksum is a valid no-op
(`skipped_existing`), not a duplicate load. The manifest is the audit record
for the run and must contain 13 source rows.

## Technical columns and metadata

The pipeline adds these technical values before Silver publication:

- `source_month`: source month derived from the filename.
- `pipeline_run_id`: unique ingestion run identifier.
- `ingestion_ts`: UTC ingestion time.
- `source_file`: original filename.
- `source_checksum`: SHA-256 checksum used to detect accidental replacement.
- `ingestion_status`: `uploaded`, `skipped_existing` or `failed` in the
  manifest. Same-name/different-checksum content is an immutable collision and
  must fail rather than overwrite Bronze.

## Quality rules

- All 12 expected months must be present.
- Required source columns must exist and keep a documented type.
- Pickup time must not be after dropoff time.
- Trip distance and fare measures must not be negative.
- Zone identifiers must match the lookup table where applicable.
- Duplicate rates and null rates must be measured and compared with agreed
  thresholds.
- Monthly and annual record counts must reconcile across Bronze, Silver and
  Gold within documented transformation rules.

## Publication rule

Gold is publishable only when DQ and reconciliation checks pass. Power BI
refresh must be downstream of that gate.
