# Enforced pipeline contract

This is the execution order implemented by the repository. A downstream stage
must never read the local source directory directly.

```text
source folder
  -> MinIO bronze/nyc_tlc               (Python direct upload, verified)
  -> Apache Iceberg Bronze              (raw files + source metadata)
  -> Apache Iceberg Silver + clean Parquet (read Bronze only)
  -> ClickHouse temporary Silver views  (read MinIO Silver)
  -> dbt Gold compute-only views + tests (read ClickHouse Silver views)
  -> staged MinIO Apache Iceberg Gold    (validated then catalog-promoted)
  -> ClickHouse external Gold views     (read MinIO Gold on demand)
  -> Power BI                            (read ClickHouse views through ODBC)
```

## Layer responsibilities

| Layer | Physical location | Input | Output | Rule |
|---|---|---|---|---|
| Source | `D:\DataPlatform\nyc-tlc-data\source` | 12 Yellow monthly Parquet + lookup CSV | local files | never mutated by the pipeline |
| Bronze | raw objects plus catalog tables `bronze.*` | local source files | immutable raw evidence and Iceberg source metadata | checksum verified; same-name/different-checksum collisions fail |
| Silver | Iceberg `silver.tlc_trips`, `silver.taxi_zone` and local Parquet | Bronze objects | typed, clean canonical trips and lookup | null, range, duplicate and reconciliation gates |
| Query Silver | ClickHouse `silver.*` external views | MinIO Silver Iceberg | SQL source for dbt and BI | views contain no MergeTree data parts |
| Gold compute | ClickHouse `gold.*` SQL views | ClickHouse Silver views | dbt star-schema result stream | no MergeTree data parts |
| Gold | versioned `s3://lakehouse/iceberg/_staging/<run_id>/gold/<table>` promoted in catalog | validated dbt views | SCD2 dimensions, facts and aggregate | staged release, row-count gate and catalog rollback |
| Query Gold | ClickHouse `gold.*` external views | MinIO Gold Iceberg | SQL serving for BI | views contain no Gold layer data |
| Gold metadata | `s3://lakehouse/iceberg/gold/_metadata/gold_manifest.json` | released Gold Iceberg | counts and release pointer | does not duplicate the fact outside Iceberg |

## Required gates

1. Inventory: exactly 12 Yellow Parquet files and one lookup CSV. Green files,
   if present in the source directory, are intentionally ignored.
2. Ingestion: every manifest row has a successful Bronze status.
3. Silver: all 12 Yellow files succeed; required columns are non-null and row counts
   reconcile; invalid/outlier rows are excluded from clean Silver.
4. Iceberg: canonical `silver.tlc_trips` is registered, readable and has a
   current snapshot.
5. ClickHouse Silver views: counts equal the Silver manifest.
6. dbt: models, SCD2 snapshots, uniqueness, not-null and relationship tests pass.
7. Gold Iceberg: all physical Gold tables publish with expected row counts.
8. ClickHouse Gold views: final objects are views and read MinIO successfully.
9. Gold manifest: published only after all previous gates pass.

The `-Full` PowerShell entry point follows this exact order. It passes the
local source directory only to ingestion; the Silver command has no
`--source-dir` argument and therefore reads MinIO Bronze.
