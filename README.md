# NYC TLC Lakehouse

Local end-to-end lakehouse pipeline for NYC TLC **Yellow Taxi 2024** data. The
project uses lightweight Python ingestion instead of Airbyte,
MinIO for object storage, Apache Iceberg/PyIceberg for Silver and Gold,
ClickHouse for SQL serving, dbt Core for transformations/tests and Power BI for
consumption.

![NYC TLC Lakehouse pipeline](docs/nyc-tlc-lakehouse-pipeline.svg)

The authoritative layer contract is in
[`docs/pipeline-contract.md`](docs/pipeline-contract.md).

## What the pipeline guarantees

The full run is strictly ordered and downstream stages cannot bypass the
previous layer:

```text
local source
  -> MinIO Bronze: direct checksum-verified immutable upload
  -> MinIO Silver: typed, cleaned, deduplicated Apache Iceberg
  -> ClickHouse temporary compute views/staging: dbt source and transformation
  -> MinIO Gold: SCD2 dimensions, fact and aggregate Apache Iceberg
  -> ClickHouse external views: query MinIO Gold without storing layer data
  -> Power BI: ClickHouse Gold through ODBC
```

ClickHouse is the query engine and BI endpoint. At the end of a successful full
run, Silver and Gold are represented in ClickHouse only by external views over
MinIO Iceberg. dbt may materialize temporary Gold staging objects during the
build so its SQL tests can run; Step 9 removes those objects after the validated
Gold Iceberg publication. The `gold_manifest.json` is only a release pointer.

## Data and layer locations

| Layer | Location | Contents |
|---|---|---|
| Source | `D:\DataPlatform\nyc-tlc-data\source` | 12 Yellow Parquet files + `taxi_zone_lookup.csv` |
| Bronze | `s3://lakehouse/bronze/nyc_tlc/` | immutable, checksum-verified source copy |
| Silver | `s3://lakehouse/iceberg/silver/tlc_trips` and `taxi_zone` | clean Iceberg tables and snapshots |
| Gold | `s3://lakehouse/iceberg/gold/<table>` | star schema, SCD2 dimensions, fact and aggregate Iceberg tables |
| Query serving | ClickHouse `silver.*` and `gold.*` views | external views that read MinIO on demand |
| Gold metadata | `s3://lakehouse/iceberg/gold/_metadata/gold_manifest.json` | counts and release metadata |

## Components and endpoints

- MinIO S3 API: `http://localhost:9000`
- MinIO Console: `http://localhost:9001`
- ClickHouse HTTP: `http://localhost:8123`
- ClickHouse native/ODBC: `localhost:9002`
- dbt project: `dbt_nyc/`
- Python environment: `D:\DataPlatform\nyc-lakehouse\.venv`

Port `9000` is the S3 API. Port `9001` is only the browser console and must not
be used as the Python endpoint.

## Prerequisites

- Windows 10/11, PowerShell and Git
- Docker Desktop using Linux containers
- Python 3.11+
- At least 15 GB free before a full rebuild; more is recommended for Iceberg,
  ClickHouse and local Parquet copies

## Installation

```powershell
Set-Location -LiteralPath 'D:\DataPlatform\nyc-lakehouse'
if (-not (Test-Path -LiteralPath '.env')) {
    Copy-Item -LiteralPath '.env.example' -Destination '.env'
}

if (-not (Test-Path -LiteralPath '.venv\Scripts\python.exe')) {
    py -3.11 -m venv .venv
}
Set-ExecutionPolicy -Scope Process Bypass
.\.venv\Scripts\Activate.ps1
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\scripts\start_services.ps1
```

Set the real local MinIO credentials in `.env`. Never commit `.env`.

## Run the pipeline

First verify the source inventory:

```powershell
.\scripts\inventory_sources.ps1 `
  -SourceDir 'D:\DataPlatform\nyc-tlc-data\source'
```

Run a non-mutating validation:

```powershell
.\.venv\Scripts\python.exe .\ingestion\python\ingest_landing.py `
  --source-dir 'D:\DataPlatform\nyc-tlc-data\source' `
  --bucket lakehouse `
  --bronze-prefix 'bronze/nyc_tlc' `
  --dry-run
```

Run only ingestion:

```powershell
.\.venv\Scripts\python.exe .\ingestion\python\ingest_landing.py `
  --source-dir 'D:\DataPlatform\nyc-tlc-data\source' `
  --bucket lakehouse `
  --bronze-prefix 'bronze/nyc_tlc'
```

Run all stages after preflight:

```powershell
.\scripts\run_pipeline.ps1 `
  -SourceDir 'D:\DataPlatform\nyc-tlc-data\source' `
  -Full
```

The `-Full` command executes, in order:

1. inventory;
2. source → immutable Bronze upload with checksum verification;
3. Bronze -> Silver Iceberg on an isolated run branch;
4. register external Silver views and run Iceberg data-quality gates;
5. dbt SQL run/tests using compute-only ClickHouse views;
6. publish a run-scoped staged Gold Iceberg release;
7. validate and promote the Iceberg catalog release;
8. mount promoted Gold as ClickHouse external views;
9. publish the Gold release manifest and dbt lineage artifacts;
10. report Iceberg maintenance candidates in dry-run mode.

The source directory is passed only to ingestion. Silver reads MinIO Bronze;
Gold reads validated ClickHouse Silver views; ClickHouse never stores pipeline
data, and the active Gold catalog is changed only after the staged release passes.

## Validation

```powershell
.\.venv\Scripts\python.exe .\validation\validate_silver_iceberg.py
.\.venv\Scripts\python.exe -m pytest -q
Push-Location .\dbt_nyc
..\.venv\Scripts\dbt.exe run --profiles-dir . --threads 2
..\.venv\Scripts\dbt.exe test --profiles-dir . --threads 1
Pop-Location
```

Important gates are: 12 Yellow Parquet files and one lookup; 13 successful
ingestion rows; no required Silver nulls; valid range and duplicate checks; ClickHouse
row-count reconciliation; dbt not-null, uniqueness and relationship tests.

## Gold model

The Gold layer contains exactly five dimensions—`dim_date`, `dim_zone`,
`dim_vendor`, `dim_rate_code` and `dim_payment`—and one transaction fact,
`fact_trip`. All business dimensions use the SCD Type 2 contract
(`*_sk`, business key, `effective_date`, `expiry_date`, `is_current`,
`created_date`, `updated_date`, `source_system`); `dim_date` is SCD Type 0.
`pickup_zone_sk` and `dropoff_zone_sk` are role-playing foreign keys to the
same `dim_zone`. The fact grain is one clean source trip. Latitude/longitude,
separate pickup/dropoff dimensions, compatibility views and aggregate facts
were removed from the active model.

ClickHouse does not enforce OLTP-style foreign keys physically, so dbt
relationship tests are the enforcement gate for the analytical star schema.

## Repository map

See [docs/repository-structure.md](docs/repository-structure.md) for the
responsibility-based folder layout and the mapping from the current stable
paths to the target structure.
See [docs/rebuild-plan.md](docs/rebuild-plan.md) before any full layer reset.
See [docs/pipeline-runbook.md](docs/pipeline-runbook.md) for the command-by-command runbook.

```text
ingestion/python/ingest_landing.py source -> Bronze direct upload
scripts/run_pipeline.ps1        ordered orchestration and stop-on-failure gates
scripts/publish_gold_iceberg.py      dbt Gold -> staged MinIO Iceberg
scripts/register_minio_views.py      ClickHouse external views -> MinIO
processing/silver/build_silver.py      Bronze -> clean Silver/Iceberg
validation/validate_silver_iceberg.py  Silver Iceberg DQ/reconciliation gate
dbt_nyc/                        Gold models, snapshots and tests
docs/pipeline-contract.md       authoritative layer contract
docs/end-to-end.md               detailed operating procedure
```

## Safety

The pipeline is idempotent by checksum. Re-running an unchanged file produces
`skipped_existing`; it does not delete source or Bronze objects. Stop the run
when MinIO reports `XMinioStorageFull`, a manifest row is `failed`, a schema
changes unexpectedly or a reconciliation gate fails.
