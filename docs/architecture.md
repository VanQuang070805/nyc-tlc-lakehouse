# NYC TLC lakehouse architecture

## End-to-end flow

```text
12 monthly Parquet + taxi-zone CSV
  -> Python ingestion (boto3, checksum, manifest, retry)
  -> MinIO Bronze / immutable objects
  -> Apache Iceberg Bronze registration + source metadata
  -> PyArrow + PyIceberg validation and transformation
  -> Apache Iceberg Silver tables
  -> ClickHouse external Silver views
  -> dbt Core Gold compute-only views/tests
  -> staged Apache Iceberg Gold release in MinIO
  -> ClickHouse external Gold views
  -> Power BI semantic model and dashboards
```

Python ingestion is intentionally a small host-side process. It replaces only
Airbyte's source-to-Bronze copy. Apache Iceberg, dbt, ClickHouse, MinIO and
Docker keep their original responsibilities.

## Component responsibilities

- **Sources:** one year of Yellow Taxi Parquet files and the taxi-zone lookup.
- **Python ingestion:** discover exactly 13 files, calculate SHA-256, upload to
  MinIO S3 API, write manifest, skip unchanged objects and expose retryable
  failures.
- **MinIO:** S3-compatible object storage for Bronze, Silver Iceberg and Gold
  Iceberg data files.
- **Bronze:** immutable source-preserving copy for audit, replay and reprocess.
- **PyArrow/PyIceberg:** local processing and Iceberg table management.
- **Apache Iceberg:** table format, schema, snapshots and partitions for
  Bronze, Silver and Gold.
- **ClickHouse:** SQL serving and analytical query engine. Its final Silver and
  Gold objects are external views over MinIO; it is not the layer-of-record.
- **dbt Core:** SQL transformations, tests, documentation and Gold lineage.
- **Power BI:** semantic model, measures and dashboards.
- **Docker Compose:** local runtime for MinIO and ClickHouse only.

## Endpoint rule

Host-side Python uses `http://localhost:9000` (S3 API). The browser console is
`http://localhost:9001`. A container-to-container client may use `http://minio:9000`
only when both services share the same Docker network.

## Control flow

Manifest completeness, checksum, schema validation, DQ, reconciliation, dbt
tests, Gold Iceberg publication and final external-view checks are release
gates. Power BI must refresh only after all gates pass.
