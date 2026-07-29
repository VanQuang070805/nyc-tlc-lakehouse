# Gold star schema

## Grain

The business process is one Yellow Taxi trip. The transactional fact view
`gold.fct_trips` has exactly one row per source trip. The aggregate table
`gold.fct_daily_trips` remains available for lightweight dashboards and keeps
the existing daily aggregate contract.

`source_month` is technical lineage and partition metadata. It is not the
business time dimension. Reporting time comes from `pickup_datetime` through
`gold.dim_date`.

## Dimensions

| Model | Grain | Main role |
| --- | --- | --- |
| `dim_date` | One row per date present in the fact | Day/month/quarter/year hierarchy |
| `dim_zone` | One row per TLC location version | Pickup and dropoff role-playing dimension |
| `dim_payment_type` | One row per payment-code version | Payment mix and revenue analysis |
| `dim_rate_code` | One row per rate-code version | Rate and fare analysis |
| `dim_vendor` | One row per vendor-code version | Vendor comparison |

Every dimension separates its generated surrogate key from the source
business key:

| Dimension | Surrogate key | Business key |
| --- | --- | --- |
| `dim_date` | `date_sk` | `date_key` / `date_day` |
| `dim_zone` | `zone_sk` | `location_id` |
| `dim_payment_type` | `payment_type_sk` | `payment_type_id` |
| `dim_rate_code` | `rate_code_sk` | `rate_code_id` |
| `dim_vendor` | `vendor_sk` | `vendor_id` |

Surrogate key `0` is the `Unknown` member in every dimension. Facts use only
surrogate keys for relationships; the source business codes remain in the
dimensions for traceability and reporting.

## SCD Type 2 for business dimensions

All dimensions except `dim_date` use SCD Type 2. The dbt snapshots are
`snap_dim_zone`, `snap_dim_payment_type`, `snap_dim_rate_code` and
`snap_dim_vendor`. A change to a tracked descriptive attribute creates a new
version while the previous version remains queryable. The dimensions contain
the following SCD columns in addition to their business attributes:

```text
<dimension>_sk
<business_key>
<descriptive_attributes>
valid_from
valid_to
is_current
version
record_hash
```

The surrogate key is unique per business-key version. The business key is
intentionally not unique in the physical dimension because multiple historical
versions are allowed. The initial run creates one current version per observed
business key. Future lookup or code-description changes are captured by
running `dbt snapshot`; the fact view resolves the correct version using
`ingestion_ts` and ClickHouse `ASOF LEFT JOIN`.

`dim_date` is Type 0 because calendar attributes do not change. Payment,
rate and vendor code descriptions are therefore also historized, even though
the current source has only one version for each observed code. The current
source does not provide official effective dates, so snapshot time is used as
the change boundary. If the data provider later supplies effective dates, the
snapshot/model should use those dates instead.

The date dimension contains `is_2024_reporting_period`. Use that flag for the
main 2024 report. A few source timestamps fall outside 2024; retaining their
dates prevents orphan date keys and makes the anomaly visible instead of
silently discarding rows.

## Facts

### `gold.fct_trips`

This is a view, deliberately chosen because the machine currently has very
little free disk space. It exposes the foreign keys and additive measures:

```text
date_sk
pickup_zone_sk
dropoff_zone_sk
payment_type_sk
rate_code_sk
vendor_sk
passenger_count
trip_distance
fare_amount
tip_amount
tolls_amount
total_amount
duration_minutes
```

### `gold.fct_daily_trips`

This is the existing aggregate table used for dashboard performance. Its
current contract is preserved so existing Power BI work is not broken. A
future rebuild can add dropoff, payment, rate and vendor grouping after the
machine has enough free space for the larger aggregate.

## Validation gates

The deployment is accepted only when:

- every dimension key is non-null and unique;
- `dim_date` covers the dates present in the fact;
- `count(gold.fct_trips)` equals the validated Silver row count;
- `sum(gold.fct_daily_trips.trip_count)` equals the same row count;
- `dbt build` and `dbt test` pass.
