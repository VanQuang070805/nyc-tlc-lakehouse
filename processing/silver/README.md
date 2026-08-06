# Silver transformation

`build_silver.py` reads immutable Bronze objects from MinIO, or local source
files for a controlled smoke test, and creates canonical Silver Parquet plus an
Apache Iceberg table.

The transformation rules are versioned in:

```text
config/silver_transform.yml
```

The configuration defines the TLC-to-Silver column mapping, Parquet compression
and source columns to drop. `store_and_fwd_flag` is intentionally excluded from
the canonical trip contract. Numeric identifiers and measures are explicitly
cast to the contract types. Required analytical columns are filtered for nulls
in Silver, so Gold does not repeat row-level cleansing. Column names in the
canonical trip data are lowercase. The four-column taxi-zone lookup is joined
using both LocationID keys, so Silver contains pickup/dropoff borough, zone and
service-zone labels. Latitude/longitude are not fabricated or stored.

Run from the repository root:

```powershell
& .\.venv\Scripts\python.exe .\processing\silver\build_silver.py
```

For a local smoke test without writing Iceberg:

```powershell
& .\.venv\Scripts\python.exe .\processing\silver\build_silver.py `
  --source-dir 'D:\DataPlatform\nyc-tlc-data\source' `
  --skip-iceberg
```

The output includes one canonical Parquet file per month, technical lineage
columns (`source_month`, `source_file`, `pipeline_run_id`, `ingestion_ts` and
`source_checksum`) and `silver_manifest.csv`.
