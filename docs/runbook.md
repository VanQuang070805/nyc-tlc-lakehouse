# Operating runbook

This is the short operational entry point. The detailed procedure is
[`end-to-end.md`](end-to-end.md); this file is the restart/recovery checklist.

## 1. Before the first run

Run all commands in PowerShell from `D:\DataPlatform\nyc-lakehouse`.

1. Confirm the repository and source directory are at the intended paths.
2. Copy `.env.example` to `.env`; set the real MinIO password and never commit
   `.env`.
3. Confirm at least 15 GB is free on drive D; 20–30 GB is preferable.
4. Confirm the source folder contains exactly 12 monthly Parquet files and one
   taxi-zone CSV.
5. Confirm the Python venv exists and install `requirements.txt`.

## 2. Start the lightweight runtime

```powershell
Set-Location -LiteralPath 'D:\DataPlatform\nyc-lakehouse'
Set-ExecutionPolicy -Scope Process Bypass
.\scripts\start_services.ps1
Invoke-WebRequest -UseBasicParsing http://localhost:9000/minio/health/live
Invoke-WebRequest -UseBasicParsing http://localhost:8123/ping
```

Open `http://localhost:9001` for the MinIO Console. Do not use port 9001 as the
Python S3 endpoint. Airbyte UI at port 8000 is not required.

## 3. Run Python ingestion

Pilot and validate first:

```powershell
.\scripts\inventory_sources.ps1 -SourceDir 'D:\DataPlatform\nyc-tlc-data\source'
.\.venv\Scripts\python.exe .\ingestion\python\ingest_landing.py `
  --source-dir 'D:\DataPlatform\nyc-tlc-data\source' `
  --dry-run
```

Then upload:

```powershell
.\.venv\Scripts\python.exe .\ingestion\python\ingest_landing.py `
  --source-dir 'D:\DataPlatform\nyc-tlc-data\source'
```

Input is the 13 source files. Output is 13 objects under
`s3://lakehouse/bronze/nyc_tlc/` and
`data/metadata/ingestion_manifest.csv`. The gate is 13 rows with no `failed`
status. Re-running is safe because unchanged objects become
`skipped_existing`.

## 4. Validate Bronze

```powershell
$manifest = Import-Csv .\data\metadata\ingestion_manifest.csv
$manifest.Count
$manifest | Group-Object status | Select-Object Name,Count
$manifest | Where-Object status -eq 'failed' | Format-List source_file,error
```

In MinIO Console, select **Buckets → lakehouse → bronze → nyc_tlc** and confirm
the same 13 objects. Do not delete or manually edit Bronze objects.

## 5. Continue downstream

Only after the Bronze gate passes:

1. Build/read the Silver Apache Iceberg tables using PyArrow/PyIceberg.
2. Run schema, null, range, duplicate, referential-integrity and reconciliation
   checks; quarantine invalid rows.
3. Publish validated serving tables/views to ClickHouse.
4. From `dbt_nyc`, run `dbt build` and `dbt test`.
5. Refresh Power BI only after the Gold and reconciliation gates pass.

Airbyte setup, source HTTP server and Airbyte job IDs are intentionally not part
of this run order.

## 6. One-command full run

After the Bronze gate is known to pass, the following command runs the remaining
local stages in order: Silver, DQ, ClickHouse, dbt build and dbt test. It stops
at the first failed gate. Do not use it before checking free disk space.

```powershell
.\scripts\run_pipeline.ps1 -SourceDir 'D:\DataPlatform\nyc-tlc-data\source' -Full
```

Equivalent individual commands, useful when debugging, are documented in
[`end-to-end.md`](end-to-end.md).

## 7. Stop conditions

Stop when a month is missing, more than one lookup CSV exists, source checksum
changes unexpectedly, MinIO/ClickHouse health fails, disk space is low, a
manifest row is `failed`, schema changes, or reconciliation fails.
