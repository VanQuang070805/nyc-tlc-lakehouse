# Olist Lakehouse — Data Documentation

## Lineage

```text
src/*.csv
  -> MinIO warehouse/bronze/raw/ (immutable source copy)
  -> scripts/01_build_silver.py
  -> artifacts/silver/*.parquet + MinIO silver/
  -> dbt staging -> intermediate -> marts
  -> artifacts/olist.duckdb + MinIO gold/
  -> Iceberg REST catalog: bronze.*, silver.*, gold.*
```

MinIO is the physical object store. Iceberg is the table format and metadata
layer that manages table metadata and snapshots on top of that object store.
DuckDB is the local SQL engine; dbt declares and tests transformations; Airflow
orchestrates the batch steps.

## Layer contracts

| Layer | Storage / format | Contract |
|---|---|---|
| Bronze | MinIO CSV and Iceberg tables | Exact source records; no business cleaning. |
| Silver | Parquet and Iceberg tables | Empty text becomes `NULL`; dates parsed; city/state standardized; critical keys required; exact duplicates removed. |
| Gold | dbt DuckDB tables, Parquet and Iceberg | Analytics-ready star schema with tested surrogate keys. |

## Silver data-quality rules

- Every source table is profiled before changes.
- Records without each table's critical business key are rejected from Silver.
- City values use title case; state values use uppercase.
- Olist date fields are parsed as timestamps; invalid dates become `NULL`.
- For `geolocation`, the most frequent coordinate/city/state combination is retained for each ZIP prefix, preventing many-to-many joins.
- The before/after report is written to `artifacts/silver_quality_report.json`.

## Gold star schema

| Table | Grain | Primary key |
|---|---|---|
| `dim_date` | One calendar date used by purchases/deliveries | `date_key` |
| `dim_customer` | One Olist `customer_id` | `customer_key` |
| `dim_seller` | One seller | `seller_key` |
| `dim_product` | One product | `product_key` |
| `fact_order_item` | One `(order_id, order_item_id)` | `order_item_key` |

`fact_order_item` carries `order_status` as a degenerate dimension. Payment
data remains in Silver because payment value is at order grain and allocating it
to individual items would require an explicit allocation rule. See the detailed
column definitions in `olist_gold_data_dictionary.md`.

## Quality tests

dbt validates not-null and unique surrogate/business keys for every Gold table,
plus fact-to-dimension relationships. `scripts/04_validate_gold.py` repeats the
critical row-count and primary-key checks after dbt completes.
