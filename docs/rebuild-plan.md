# Plan: rebuild Bronze, Silver and Gold from scratch

> Version: 2026-08-06. The current baseline is Bronze empty, Silver empty,
> Gold empty, and the local source directory preserved.

## 1. Objective

Rebuild the three data layers using one consistent pipeline:

```text
Source files
  -> Python ingestion
  -> Bronze raw objects in MinIO
  -> Python cleaning
  -> Silver Apache Iceberg in MinIO
  -> dbt star-schema transformation
  -> Gold Iceberg tables in MinIO
  -> ClickHouse external views
  -> BI queries
```

## 1.1 How to use this plan

Run the phases strictly from top to bottom. Every phase has four things to
record: **Input**, **Command**, **Output** and **Gate**. Do not start the next
phase until its gate passes. The full rebuild is intentionally split into
small checkpoints so a failure can be isolated without rebuilding everything.

| Phase | Main responsibility | Storage/result |
|---|---|---|
| 0 | Freeze environment and create run ID | Local evidence only |
| 1 | Inventory and validate source files | Source inventory |
| 2 | Ingest immutable raw data | MinIO Bronze |
| 3 | Clean, type and enrich records | MinIO Silver Iceberg |
| 4 | Run data-quality and reconciliation gates | DQ report + pass/fail |
| 5 | Build the Kimball star schema | dbt Gold compute views |
| 6 | Publish validated Gold release | MinIO Gold Iceberg |
| 7 | Expose Gold to the query engine | ClickHouse external views |
| 8 | Collect evidence and certify BI | Run completion record |

PowerShell commands in this document are run from the repository root unless
the command is inside a `Push-Location` block. A command that changes MinIO or
ClickHouse state is explicitly marked as mutating. Commands marked dry-run,
inventory, parse or test are safe to repeat.

## 1.2 Canonical entry points

Use only these files for the rebuild; do not recreate the deleted Airbyte or
legacy `src/` entry points:

```text
ingestion/python/ingest_landing.py       source -> MinIO Bronze
processing/silver/build_silver.py        Bronze -> Silver Apache Iceberg
validation/validate_silver_iceberg.py   Silver DQ/reconciliation gate
dbt_nyc/                                 Silver -> Gold star schema SQL
scripts/publish_gold_iceberg.py          dbt Gold -> MinIO Gold Iceberg
scripts/register_minio_views.py          MinIO Iceberg -> ClickHouse views
scripts/run_pipeline.ps1                 ordered end-to-end orchestration
```

The active Gold schema is:

```text
dim_date
dim_zone
dim_vendor
dim_rate_code
dim_payment
fact_trip
```

Latitude and longitude are not part of the new Silver or Gold contract.

## 2. Scope

### 2.1 Data that may be deleted

Only these MinIO prefixes and Iceberg registrations are in scope:

```text
bronze/nyc_tlc/
iceberg/bronze/
iceberg/silver/
iceberg/gold/
iceberg/gold_v2/
iceberg/gold_ext/
```

The corresponding catalog namespaces/tables are also rebuilt. The current
`reset_layers.py` intentionally protects Bronze, so it must be extended with
an explicit `--include-bronze` confirmation before this plan is executed.

### 2.2 Data that must be preserved

The following are never deleted by the rebuild:

```text
D:\DataPlatform\nyc-tlc-data\source\
MinIO objects outside the listed prefixes
Git repository and source code
.env and credentials
```

The source files are the recovery point for the complete rebuild. Bronze will
be recreated from those files, so the source directory must be verified before
deletion.

## 3. Preconditions and stop conditions

Do not begin deletion unless all checks pass:

- Docker Desktop is running.
- MinIO API responds at `http://localhost:9000/minio/health/live`.
- ClickHouse responds at `http://localhost:8123/ping`.
- Source inventory contains exactly 12 Yellow Parquet files and one lookup CSV.
- The lookup schema is `LocationID,Borough,Zone,service_zone`.
- D: has at least 15 GB free before a 12-month rebuild.
- `.env` exists and MinIO credentials are valid.
- A dry-run inventory shows only the intended prefixes.

Stop immediately if MinIO returns `403`, `409`, `503`, `XMinioStorageFull`,
Iceberg metadata cannot be read, or any source file is missing.

## 4. Execution steps

### Step A — freeze and inspect

Run from `D:\DataPlatform\nyc-lakehouse`:

```powershell
docker ps
Invoke-WebRequest -UseBasicParsing http://localhost:9000/minio/health/live
Invoke-WebRequest -UseBasicParsing http://localhost:8123/ping
Get-PSDrive D
.\scripts\inventory_sources.ps1 -SourceDir D:\DataPlatform\nyc-tlc-data\source
```

Record the output in the run log. Do not continue if the source inventory is
not exactly 13 files.

### Step B — inspect the destructive scope

```powershell
.\.venv\Scripts\python.exe .\scripts\reset_layers.py --layer all --include-bronze
```

Review the `PLAN` lines. The command must show only Bronze, Silver and Gold
prefixes intended by this document. It must not show the source directory.

### Step C — delete the old three layers

After the dry-run output is verified:

```powershell
.\.venv\Scripts\python.exe .\scripts\reset_layers.py --layer all --include-bronze --confirm
```

Expected gate:

```text
RESET_LAYERS=PASS
```

Verify that the old catalog tables are gone before rebuilding.

### Step D — ingest source into Bronze

```powershell
.\.venv\Scripts\python.exe .\ingestion\python\ingest_landing.py `
  --source-dir D:\DataPlatform\nyc-tlc-data\source
```

Expected output: 12 Yellow files plus one lookup uploaded or skipped by
checksum under `s3://lakehouse/bronze/nyc_tlc/`. Bronze remains raw.

Bronze is raw MinIO storage in the target design; it is not required to be an
Iceberg table. The Silver builder reads the raw Bronze Parquet objects.

### Step E — build Silver Iceberg

```powershell
.\.venv\Scripts\python.exe .\processing\silver\build_silver.py
```

Silver must apply `config/silver_transform.yml` and produce:

- lowercase canonical columns;
- typed numeric and datetime fields;
- required-null filtering;
- 2024 date-range filtering;
- pickup time strictly before dropoff time;
- positive passenger count and trip distance;
- non-negative monetary values;
- configured outlier limits;
- exact duplicate removal;
- removal of `store_and_fwd_flag` and `Airport_fee`;
- pickup/dropoff zone enrichment from the four-column lookup;
- no latitude/longitude columns;
- Silver Iceberg tables in MinIO.

### Step F — validate Silver

```powershell
.\.venv\Scripts\python.exe .\scripts\register_minio_views.py --silver-only
.\.venv\Scripts\python.exe .\validation\validate_silver_iceberg.py
```

The gate must pass before dbt is started. Validate the month reconciliation,
row counts, null rules, temporal rules and positive-distance rule.

### Step G — build Gold with dbt

```powershell
Push-Location .\dbt_nyc
..\.venv\Scripts\dbt.exe run --profiles-dir . --threads 2
..\.venv\Scripts\dbt.exe test --profiles-dir . --threads 1
Pop-Location
```

The Gold models must contain only the six active tables listed in Section 1.
The fact must have one row per cleaned Silver trip. All fact surrogate keys
must resolve to the appropriate dimension, with pickup/dropoff zones and
pickup/dropoff dates treated as role-playing relationships.

### Step H — publish Gold Iceberg to MinIO

```powershell
.\.venv\Scripts\python.exe .\scripts\publish_gold_iceberg.py `
  --replace --fact-by-month --fact-shards 8 --batch-size 200000
```

Expected result: six Gold Iceberg tables in MinIO. No Gold data is stored as a
local ClickHouse MergeTree table.

### Step I — mount Gold in ClickHouse

```powershell
.\.venv\Scripts\python.exe .\scripts\register_minio_views.py
```

ClickHouse must expose the six Gold tables as external views. ClickHouse is a
query engine only; MinIO remains the storage layer.

## 5. Final acceptance checks

Run these checks before using Power BI:

```powershell
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\dbt.exe parse --project-dir .\dbt_nyc --profiles-dir .\dbt_nyc
Invoke-WebRequest -UseBasicParsing http://localhost:8123/ping
```

In ClickHouse, verify:

```sql
SHOW TABLES FROM gold;
SELECT count() FROM gold.fact_trip;
SELECT count() FROM gold.dim_date;
SELECT count() FROM gold.dim_zone;
SELECT count() FROM gold.dim_vendor;
SELECT count() FROM gold.dim_rate_code;
SELECT count() FROM gold.dim_payment;
```

The result must contain exactly the six active Gold tables and no old table
names such as `dim_payment_type`, `dim_pickup_location`,
`dim_dropoff_location`, `fct_daily_trips` or `fct_trips`.

## 6. Rollback and recovery

The source directory and Bronze are the recovery source. If Silver fails,
remove only the incomplete Silver release and rerun Silver; do not delete
Bronze. If Gold fails, remove only the staged Gold release and rerun dbt and
Gold publication. Never use `--confirm` on an unreviewed prefix.

If the disk has less than 15 GB free or the process consumes unsafe memory,
stop the current build, preserve the source and Bronze data, and resume only
after capacity has been restored.

## 7. Completion record

Record the following after a successful run:

- pipeline run ID;
- source file checksums;
- Silver row count by month;
- Gold fact row count;
- Iceberg snapshot IDs;
- dbt test result;
- ClickHouse table list;
- final free disk space.


## 8. Detailed phase checklist

### Phase 0 — create a run record

Create a unique run ID and record the starting state. Do not edit source files
during the run.

```powershell
Set-Location D:\DataPlatform\nyc-lakehouse
$env:NYC_REBUILD_RUN_ID = 'rebuild-20260806-01'
Get-Date -Format o
Get-PSDrive D
docker ps
```

Input: repository, `.env`, and local source directory.
Output: run identifier and starting disk/service state.

### Phase 1 — validate source

```powershell
.\scripts\inventory_sources.ps1 `
  -SourceDir D:\DataPlatform\nyc-tlc-data\source `
  -Output config\source_inventory.csv
```

Gate: exactly 12 Yellow Parquet files and one lookup with columns
`LocationID,Borough,Zone,service_zone`.

### Phase 2 — ingest Bronze

```powershell
.\.venv\Scripts\python.exe .\ingestion\python\ingest_landing.py `
  --source-dir D:\DataPlatform\nyc-tlc-data\source `
  --bucket lakehouse `
  --bronze-prefix bronze/nyc_tlc `
  --manifest-path data\metadata\ingestion_manifest.csv `
  --run-id $env:NYC_REBUILD_RUN_ID
```

Input: local source files.
Output: raw objects under `s3://lakehouse/bronze/nyc_tlc/` and an ingestion
manifest with checksum, size and row count.
Gate: 13 records are `uploaded` and none is `failed`. Bronze is raw MinIO
storage; no Bronze Iceberg registration is used.

### Phase 3 — build Silver Iceberg

```powershell
.\.venv\Scripts\python.exe .\processing\silver\build_silver.py `
  --bucket lakehouse `
  --bronze-prefix bronze/nyc_tlc `
  --run-id $env:NYC_REBUILD_RUN_ID `
  --output-dir data\silver\latest
```

Input: Bronze Parquet/CSV objects.
Output: `silver.tlc_trips` and `silver.taxi_zone` in MinIO Apache Iceberg.

Silver must:

1. normalize names to lowercase and cast types;
2. remove rows missing pickup/dropoff time, passenger count, distance or either
   location ID;
3. keep pickup dates in the configured 2024 range;
4. require pickup time strictly before dropoff time;
5. require passenger count 1–10 and trip distance greater than 0 and at most
   200 miles;
6. enforce fare/total outlier limits and non-negative monetary values;
7. remove exact duplicates;
8. remove `store_and_fwd_flag` and `Airport_fee`;
9. join pickup/dropoff LocationID to the four-column lookup;
10. reject any latitude or longitude output column;
11. commit the Iceberg snapshot only after all 12 months pass.

Gate: the manifest has 12 `succeeded` months and the Iceberg snapshot is
readable.

### Phase 4 — validate Silver

```powershell
.\.venv\Scripts\python.exe .\scripts\register_minio_views.py --silver-only
.\.venv\Scripts\python.exe .\validation\validate_silver_iceberg.py
```

Output: ClickHouse external Silver views and `data/metadata/dq_report.json`.
Gate: null, time-order, distance and month-reconciliation checks pass.

### Phase 5 — build Gold with dbt

```powershell
Push-Location .\dbt_nyc
..\.venv\Scripts\dbt.exe debug --profiles-dir .
..\.venv\Scripts\dbt.exe run --profiles-dir . --threads 2
..\.venv\Scripts\dbt.exe test --profiles-dir . --threads 1
Pop-Location
```

Input: ClickHouse external views over Silver Iceberg.
Output: exactly these six compute models:

```text
gold.dim_date
gold.dim_zone
gold.dim_vendor
gold.dim_rate_code
gold.dim_payment
gold.fact_trip
```

Gate: dimension surrogate keys are unique, SCD metadata exists, and all fact
foreign-key relationship tests pass. Old models such as
`dim_payment_type`, `dim_pickup_location`, `dim_dropoff_location`,
`fct_trips` and `fct_daily_trips` must not exist.

### Phase 6 — publish Gold Iceberg

```powershell
.\.venv\Scripts\python.exe .\scripts\publish_gold_iceberg.py `
  --replace --fact-by-month --fact-shards 8 --batch-size 200000 `
  --run-id $env:NYC_REBUILD_RUN_ID
```

Input: validated dbt Gold views.
Output: six staged and promoted Gold Iceberg tables in MinIO.
Gate: the Gold manifest reports six physical tables and a positive fact row
count. On failure, clean only the run-scoped staging prefix.

### Phase 7 — mount Gold and certify BI

```powershell
.\.venv\Scripts\python.exe .\scripts\register_minio_views.py
Invoke-WebRequest -UseBasicParsing http://localhost:8123/ping
```

Output: ClickHouse external views for the six Gold tables.
Gate: `SHOW TABLES FROM gold` contains exactly the six active tables and
ClickHouse has not created local pipeline data parts.

### Phase 8 — final evidence

Save the following with the run record:

- Silver manifest and DQ report;
- Gold Iceberg manifest;
- dbt test result;
- Iceberg snapshot IDs;
- final disk space;
- row counts of all six Gold tables;
- output of `SHOW TABLES FROM gold`.

Stop the rebuild if disk space drops below 15 GB, memory becomes unsafe,
MinIO returns `403`, `409`, `503` or `XMinioStorageFull`, or Iceberg
metadata cannot be read.
