# Gold star schema

Gold is a Kimball star schema published as Apache Iceberg tables in MinIO.
ClickHouse exposes those tables as external query views and does not persist a
second copy of the data.

## Grain

`fact_trip` has one row for one cleaned Yellow Taxi trip. Silver has already
standardized names and types, removed the notebook-defined invalid rows,
removed exact duplicates, removed `store_and_fwd_flag` and `Airport_fee`, and
joined the four-column TLC lookup to both location IDs. No latitude or
longitude is created or stored.

## Tables

| Table | Business key | Surrogate key | SCD |
|---|---|---|---|
| `dim_date` | `date_key` | `date_sk` | Type 0, generated through 2030-12-31 |
| `dim_zone` | `location_id` | `zone_sk` | Type 2 |
| `dim_vendor` | `vendor_id` | `vendor_sk` | Type 2 |
| `dim_rate_code` | `rate_code_id` | `rate_code_sk` | Type 2 |
| `dim_payment` | `payment_type_id` | `payment_sk` | Type 2 |
| `fact_trip` | `trip_id` | `trip_id` | Transaction fact |

All surrogate keys are `Int32`. Unknown dimension members use surrogate key
`0`, allowing the fact to remain referentially complete even if a future
source contains an unmapped business key.

## SCD Type 2 contract

Every business dimension contains its surrogate key, business key,
`effective_date`, `expiry_date`, `is_current`, `created_date`, `updated_date`
and `source_system`. A changed descriptive value must close the current row
and open a new row; the previous row is never overwritten. The current static
2024 source produces one current version per business key.

## Fact relationships

```text
dim_date.date_sk            1 ─── * fact_trip.pickup_date_sk
dim_date.date_sk            1 ─── * fact_trip.dropoff_date_sk
dim_zone.zone_sk            1 ─── * fact_trip.pickup_zone_sk
dim_zone.zone_sk            1 ─── * fact_trip.dropoff_zone_sk
dim_vendor.vendor_sk        1 ─── * fact_trip.vendor_sk
dim_rate_code.rate_code_sk  1 ─── * fact_trip.rate_code_sk
dim_payment.payment_sk      1 ─── * fact_trip.payment_sk
```

`pickup_zone_sk` and `dropoff_zone_sk` are two role-playing relationships to
the same `dim_zone`; separate physical pickup/dropoff dimensions are not
needed. Similarly, the two date keys are role-playing relationships to the
same `dim_date`.

## Measures

The additive measures are `trip_distance`, `fare_amount`, `extra`, `mta_tax`,
`tip_amount`, `tolls_amount`, `improvement_surcharge`,
`congestion_surcharge` and `total_amount`. `passenger_count` can be summed as
a trip-level reported count, but averages and ratios should use explicit
business definitions. Datetimes and dimension keys are not measures.

## Publication order

1. Build and validate Silver Iceberg in MinIO.
2. Register Silver as ClickHouse external views.
3. Run dbt views for the five dimensions and `fact_trip`.
4. Run dbt relationship, uniqueness and not-null tests.
5. Publish exactly the six Gold tables to the staged Iceberg namespace.
6. Promote the staged namespace and mount the six promoted tables in
   ClickHouse.
