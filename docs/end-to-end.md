# End-to-end execution

Run commands from `D:\DataPlatform\nyc-lakehouse`.

## 1. Start services

```powershell
Set-Location D:\DataPlatform\nyc-lakehouse
.\.venv\Scripts\python.exe --version
.\scripts\start_services.ps1
```

Expected endpoints: MinIO API `http://localhost:9000`, MinIO Console
`http://localhost:9001`, ClickHouse `http://localhost:8123/ping`.

## 2. Check source files

The source directory must contain exactly twelve Yellow Parquet files and one
`taxi_zone_lookup.csv` with `LocationID,Borough,Zone,service_zone`.

```powershell
.\scripts\inventory_sources.ps1 -SourceDir D:\DataPlatform\nyc-tlc-data\source
```

## 3. Ingest to Bronze

Python uploads immutable source objects to MinIO. Bronze is raw and is not
cleaned or renamed.

```powershell
.\.venv\Scripts\python.exe .\ingestion\python\ingest_landing.py --source-dir D:\DataPlatform\nyc-tlc-data\source
```

Output: `s3://lakehouse/bronze/nyc_tlc/` and an ingestion manifest. Bronze is
raw MinIO object storage, not an Iceberg table.

## 4. Build and validate Silver

```powershell
.\.venv\Scripts\python.exe .\processing\silver\build_silver.py
.\.venv\Scripts\python.exe .\scripts\register_minio_views.py --silver-only
.\.venv\Scripts\python.exe .\validation\validate_silver_iceberg.py
```

Silver applies `config/silver_transform.yml`: lowercase names, typed columns,
null filtering, date range, pickup-before-dropoff, non-positive distance and
passenger removal, monetary checks, exact duplicate removal, source-column
removal and four-column zone lookup enrichment. Silver tables are Iceberg in
MinIO; ClickHouse only creates external views.

## 5. Build and test Gold

```powershell
Push-Location .\dbt_nyc
..\.venv\Scripts\dbt.exe run --profiles-dir . --threads 2
..\.venv\Scripts\dbt.exe test --profiles-dir . --threads 1
Pop-Location
```

Gold contains only `dim_date`, `dim_zone`, `dim_vendor`,
`dim_rate_code`, `dim_payment` and `fact_trip`. See
`docs/gold-models.md` for the star-schema keys and SCD contract.

## 6. Publish Gold to MinIO

```powershell
.\.venv\Scripts\python.exe .\scripts\publish_gold_iceberg.py --replace --fact-by-month --fact-shards 8 --batch-size 200000
.\.venv\Scripts\python.exe .\scripts\register_minio_views.py
```

The six promoted Gold tables are stored as Iceberg in MinIO. ClickHouse mounts
them as external views for SQL and Power BI.

## 7. One-command run

```powershell
.\scripts\run_pipeline.ps1 -SourceDir D:\DataPlatform\nyc-tlc-data\source -Full
```

Stop if a gate fails or MinIO reports insufficient storage. Do not delete Bronze
to fix a Silver or Gold failure.
