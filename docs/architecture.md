# NYC TLC lakehouse architecture

## End-to-end flow

The project uses a lightweight local lakehouse design:

local 12 monthly Parquet files + taxi_zone.csv -> Airbyte -> MinIO Bronze -> PyArrow/PyIceberg -> Apache Iceberg Silver -> ClickHouse serving layer -> dbt Gold -> Power BI

## Component responsibilities

- Sources: the one-year Yellow Taxi Parquet files and the taxi zone reference CSV.
- Airbyte: ingestion and copy control. It moves each source object into the Bronze prefix and provides job status.
- MinIO: S3-compatible object storage. It keeps raw/landing data and Iceberg data files.
- Bronze: immutable source-preserving copy. It is used for audit, replay and reprocessing.
- PyArrow/PyIceberg: local processing and Iceberg table management. It validates schema, writes Parquet data files and updates table metadata.
- Silver: typed, deduplicated and validated Iceberg tables partitioned for query efficiency.
- ClickHouse: serving and analytical SQL engine for the local project. It is not the lake storage itself.
- dbt Core: SQL transformations, documentation and tests for Gold models.
- Gold: business-ready daily facts and dimensions exposed to Power BI.
- Power BI: semantic model, measures and dashboards over Gold.

## Cross-cutting controls

Data quality, governance, monitoring and quarantine apply across all layers. The pipeline must reconcile the expected 12 months before publishing Gold. A failure in schema validation, completeness, referential integrity or annual reconciliation stops the Power BI refresh.

Spark is intentionally not part of the first local version. Add Spark only if the data volume, transformation complexity or distributed processing requirement makes PyArrow/PyIceberg insufficient.
