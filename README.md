# Olist Local Lakehouse

An executable local lakehouse for the Olist e-commerce dataset.

`Olist CSV -> MinIO Bronze -> Silver Parquet -> dbt/DuckDB Gold -> Iceberg on MinIO`

## Services

| Service | URL | Purpose |
|---|---|---|
| Airflow | http://localhost:8080 | Orchestration. Login: `admin` / `admin` |
| MinIO Console | http://localhost:9001 | Object storage for Bronze, Silver and Gold |
| MinIO API | http://localhost:9000 | S3-compatible endpoint |
| Iceberg REST Catalog | http://localhost:8181 | Iceberg metadata and snapshots |

Start or rebuild the stack after changing dependencies:

```powershell
docker compose -f compose.local.yaml up -d --build
```

In Airflow, unpause **olist_lakehouse_daily** and press Trigger DAG. It runs these tasks in order:

1. Upload immutable source CSVs to MinIO `bronze/`.
2. Audit and clean the source into Silver Parquet.
3. Upload Silver Parquet to MinIO `silver/`.
4. Run dbt models and tests to build Gold tables in `artifacts/olist.duckdb`.
5. Export Gold to Parquet, upload it to MinIO `gold/`, then publish the tables to Iceberg.
6. Validate row counts and required keys.
7. Record freshness, Silver volume and Gold quality metrics.

## Important folders

- `src/` — original Olist CSV files; do not edit them.
- `scripts/` — repeatable ingestion, Silver cleaning and Iceberg publishing scripts.
- `dbt/` — dbt staging, intermediate and Gold models.
- `airflow/dags/` — scheduled DAG.
- `artifacts/` — generated quality reports, Parquet and local DuckDB database. It is ignored by Git.

Read `docs/data_documentation.md` for lineage, quality rules and Gold grain.
Read `docs/operating_runbook.md` for monitoring, recovery and production notes.

## Manual run (optional)

```powershell
docker exec olist-airflow python /opt/airflow/scripts/01_build_silver.py
docker exec olist-airflow sh -c 'cd /opt/airflow/dbt && DUCKDB_PATH=/opt/airflow/artifacts/olist.duckdb SILVER_PATH=/opt/airflow/artifacts/silver dbt build --profiles-dir .'
docker exec olist-airflow python /opt/airflow/scripts/02_publish_minio.py --layer all
docker exec olist-airflow python /opt/airflow/scripts/03_publish_iceberg.py
```
