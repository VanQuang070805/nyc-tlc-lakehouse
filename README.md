# NYC TLC Lakehouse

Personal end-to-end data lakehouse project using one year of NYC TLC Yellow Taxi data.

## Scope

- 12 monthly Yellow Taxi Parquet files plus `taxi_zone.csv`.
- Bronze: immutable landing copy in MinIO.
- Silver: validated Apache Iceberg tables.
- Gold: analytics-ready ClickHouse tables built with dbt Core.
- Consumption: Power BI connects to the ClickHouse Gold layer.

## Repository map

- `config/`: source manifest and local configuration examples.
- `data/`: local development mount points; real data is ignored by Git.
- `ingestion/airbyte/`: Airbyte connection and run guidance.
- `src/`: Silver processing, quality checks, governance and monitoring entry points.
- `dbt_nyc/`: dbt models and tests for the Gold layer.
- `scripts/`: Windows preflight, source inventory and orchestration entry points.
- `docs/`: architecture, data contract and runbook.
- `powerbi/`: Power BI connection guidance.

## Quick start

1. Copy `.env.example` to `.env` and edit local paths/passwords.
2. Run `powershell -ExecutionPolicy Bypass -File .\scripts\check_environment.ps1`.
3. Put the 12 Parquet files and `taxi_zone.csv` in the source directory.
4. Run `powershell -ExecutionPolicy Bypass -File .\scripts\inventory_sources.ps1`.
5. Start local services with `docker compose --env-file .env up -d`.
6. Configure and run the 13 Airbyte connections as described in `ingestion/airbyte/README.md`.
7. Build Silver, run data quality checks, then run `dbt build`.
8. Connect Power BI only after the Gold reconciliation checks pass.

The orchestration script is intentionally a controlled starter skeleton. It stops before destructive or environment-specific actions until the Airbyte connection IDs and local credentials are configured.

## Important

Do not commit source data, `.env`, passwords, API keys, database files or generated Word/Excel files. See `.gitignore`.
