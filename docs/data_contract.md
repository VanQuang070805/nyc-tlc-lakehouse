# Data contract

## Scope

The expected source package contains exactly 12 Yellow Taxi Parquet files covering one calendar year and one `taxi_zone.csv` reference file.

Each Parquet filename must expose a `YYYY-MM` value, for example `yellow_tripdata_2024-01.parquet`.

## Technical columns

The pipeline adds these columns before Silver publication:

- `source_month`: source month derived from the filename.
- `pipeline_run_id`: unique run identifier.
- `ingestion_ts`: UTC ingestion time.
- `source_file`: original filename.
- `source_checksum`: checksum used to detect accidental replacement.

## Quality rules

- All 12 expected months must be present.
- Required source columns must exist and keep a documented type.
- Pickup time must not be after dropoff time.
- Trip distance and fare measures must not be negative.
- Zone identifiers must match the lookup table where applicable.
- Duplicate rates and null rates must be measured and compared with agreed thresholds.
- Monthly and annual record counts must reconcile across Bronze, Silver and Gold within documented transformation rules.

## Publication rule

Gold is publishable only when the DQ and reconciliation checks pass. Power BI refresh must be downstream of that gate.
