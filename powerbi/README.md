# Power BI

Power BI reads the Gold Iceberg tables through ClickHouse. ClickHouse is only
the query engine; the three pipeline layers remain in MinIO.

## Connection

Create a 64-bit ClickHouse ODBC DSN with `Host=localhost`, `Port=8123`,
`Database=gold`, `User=default` and the password from `.env`. Test the DSN,
then in Power BI choose **Get data -> ODBC -> NYC_TLC_ClickHouse**.

The active Gold objects are:

| Dimension/fact | Key used by `fact_trip` |
|---|---|
| `dim_date` | `pickup_date_sk`, `dropoff_date_sk` |
| `dim_zone` | `pickup_zone_sk`, `dropoff_zone_sk` |
| `dim_vendor` | `vendor_sk` |
| `dim_rate_code` | `rate_code_sk` |
| `dim_payment` | `payment_sk` |
| `fact_trip` | one row per cleaned Yellow Taxi trip |

Load the five small dimensions with Import. Use DirectQuery for `fact_trip` on
a low-memory machine. Create one-to-many, single-direction relationships from
each dimension surrogate key to the matching fact key. `dim_zone` is a
role-playing dimension: create two model aliases if the report needs both
pickup and dropoff zone names.

## Example measures

```DAX
Total Trips = COUNTROWS ( fact_trip )
Total Revenue = SUM ( fact_trip[total_amount] )
Total Distance = SUM ( fact_trip[trip_distance] )
Average Fare = DIVIDE ( SUM ( fact_trip[fare_amount] ), [Total Trips] )
```

Before refreshing Power BI, verify in ClickHouse:

```sql
SELECT count() FROM gold.fact_trip;
SELECT count() FROM gold.dim_date;
SELECT count() FROM gold.dim_zone;
SELECT count() FROM gold.dim_vendor;
SELECT count() FROM gold.dim_rate_code;
SELECT count() FROM gold.dim_payment;
```

Do not connect Power BI directly to Bronze or Silver, and do not commit the DSN
password or `.env` file.
