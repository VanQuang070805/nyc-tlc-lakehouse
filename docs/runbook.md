# Operating runbook

This is the short entry point. The detailed task workbook and Word guide remain local generated deliverables and are intentionally ignored by Git.

## Before the first run

1. Copy `.env.example` to `.env` and change the MinIO password.
2. Confirm Docker is using Linux containers.
3. Confirm at least 15 GB is free on drive D; 20-30 GB is preferable for a one-year run.
4. Put all 12 Parquet files and `taxi_zone.csv` under the configured source directory.
5. Run `scripts/check_environment.ps1`.
6. Run `scripts/inventory_sources.ps1` and verify 13 rows.

## Run order

1. Start MinIO and ClickHouse with `docker compose --env-file .env up -d`.
2. Start the local source HTTP server.
3. Configure 13 Airbyte connections and run them sequentially.
4. Confirm every Airbyte job succeeded and record job metadata.
5. Build Silver Iceberg tables and quarantine invalid rows.
6. Run DQ and annual reconciliation.
7. Run `dbt build` and `dbt test` in `dbt_nyc`.
8. Refresh Power BI after Gold validation.

## Stop conditions

Stop the run when a month is missing, the schema changes unexpectedly, disk space is low, the MinIO or ClickHouse service is unhealthy, or reconciliation fails.
