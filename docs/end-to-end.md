# Hướng dẫn triển khai end-to-end: từ source đến Power BI

Tài liệu này là bản hướng dẫn thực hành đầy đủ cho người mới. Mỗi task đều
nêu rõ: input, chạy ở đâu, lệnh/code, output và gate. Tất cả lệnh PowerShell
chạy tại:

```powershell
D:\DataPlatform\nyc-lakehouse
```

## 0. Bản chất của pipeline

```text
Source files
  -> Python ingestion + boto3
  -> MinIO Bronze
  -> Python/PyArrow + PyIceberg
  -> Iceberg Silver + canonical Parquet
  -> Python HTTP loader
  -> ClickHouse silver
  -> dbt Core
  -> ClickHouse gold
  -> Power BI
```

Các công cụ không thay thế lẫn nhau:

- Python ingestion chỉ copy source vào Bronze, tạo checksum và manifest.
- PyArrow đọc/chuẩn hóa Parquet.
- PyIceberg ghi table format Iceberg và snapshot vào MinIO.
- DQ kiểm tra dữ liệu trước khi publish.
- ClickHouse là serving SQL.
- dbt tạo Gold models, tests và documentation.
- Power BI chỉ đọc Gold đã pass gate.

Không cần Airbyte UI, HTTP server port 8080 hay Airbyte connection/job.

## 1. Chuẩn bị lần đầu

### Input

- Repo: `D:\DataPlatform\nyc-lakehouse`.
- Source: `D:\DataPlatform\nyc-tlc-data\source`.
- 12 file `yellow_tripdata_2024-MM.parquet`.
- Một file `taxi_zone_lookup.csv` hoặc `taxi_zone.csv`.
- Docker Desktop Linux containers.

### Chạy ở đâu

PowerShell host, không chạy trong container.

### Lệnh

```powershell
Set-Location -LiteralPath 'D:\DataPlatform\nyc-lakehouse'
Set-ExecutionPolicy -Scope Process Bypass

if (-not (Test-Path -LiteralPath '.env')) {
    Copy-Item -LiteralPath '.env.example' -Destination '.env'
}

if (-not (Test-Path -LiteralPath '.venv\Scripts\python.exe')) {
    py -3.11 -m venv .venv
}

.\.venv\Scripts\Activate.ps1
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Mở `.env` và kiểm tra:

```dotenv
SOURCE_DIR=D:/DataPlatform/nyc-tlc-data/source
MINIO_ROOT_USER=minioadmin
MINIO_ROOT_PASSWORD=<password-thuc-te>
MINIO_ENDPOINT_HOST=http://localhost:9000
MINIO_API_PORT=9000
MINIO_BUCKET=lakehouse
MINIO_REGION=us-east-1
BRONZE_PREFIX=bronze/nyc_tlc
INGESTION_MANIFEST_PATH=data/metadata/ingestion_manifest.csv
ICEBERG_CATALOG_URI=sqlite:///D:/DataPlatform/nyc-lakehouse/iceberg_catalog.db
ICEBERG_WAREHOUSE=s3://lakehouse/iceberg
DATA_YEAR=2024
CLICKHOUSE_HOST=localhost
CLICKHOUSE_HTTP_PORT=8123
CLICKHOUSE_NATIVE_PORT=9002
CLICKHOUSE_USER=default
CLICKHOUSE_PASSWORD=
```

### Output/gate

```powershell
Test-Path 'D:\DataPlatform\nyc-lakehouse\.venv\Scripts\python.exe'
Test-Path 'D:\DataPlatform\nyc-tlc-data\source'
.\.venv\Scripts\python.exe --version
```

Phải có Python 3.11.x và cả hai `Test-Path` trả `True`.

## 2. Khởi động MinIO và ClickHouse

### Input

`.env`, Docker Desktop và `docker-compose.yml`.

### Chạy ở đâu

PowerShell tại repo.

### Lệnh

```powershell
.\scripts\start_services.ps1

Invoke-WebRequest -UseBasicParsing http://localhost:9000/minio/health/live
Invoke-WebRequest -UseBasicParsing http://localhost:8123/ping
docker ps
```

Port phải hiểu như sau:

- `9000`: MinIO S3 API, dùng bởi Python/PyIceberg.
- `9001`: MinIO Console, mở bằng trình duyệt.
- `8123`: ClickHouse HTTP API.
- `9002`: ClickHouse native/ODBC.

### Output/gate

MinIO và ClickHouse trả HTTP `200`. Nếu container `minio` đã được tạo trước
bằng image khác, `start_services.ps1` tái sử dụng container để không xóa volume.

## 3. Task 3 - Python ingestion vào Bronze

### 3.1. Inventory source

**Input:** thư mục source.

```powershell
.\scripts\inventory_sources.ps1 `
  -SourceDir 'D:\DataPlatform\nyc-tlc-data\source'
```

**Output:** `config/source_inventory.csv`.

**Gate:** đúng 12 Parquet và một lookup CSV. Nếu thiếu tháng hoặc sai tên, dừng.

### 3.2. Dry-run

```powershell
.\.venv\Scripts\python.exe .\scripts\ingest_landing.py `
  --source-dir 'D:\DataPlatform\nyc-tlc-data\source' `
  --bucket lakehouse `
  --prefix 'bronze/nyc_tlc' `
  --dry-run
```

Code đầy đủ nằm tại `scripts/ingest_landing.py`. Logic idempotency cốt lõi:

```python
checksum = sha256_file(path)
remote = existing_object(s3, bucket, key)
if remote and remote_metadata.get("sha256") == checksum:
    status = "skipped_existing"
else:
    s3.upload_file(
        str(path), bucket, key,
        ExtraArgs={"Metadata": {"sha256": checksum}},
    )
```

**Output:** 13 dòng `PLANNED` và `data/metadata/ingestion_manifest.csv`.

### 3.3. Upload thật

```powershell
.\.venv\Scripts\python.exe .\scripts\ingest_landing.py `
  --source-dir 'D:\DataPlatform\nyc-tlc-data\source' `
  --bucket lakehouse `
  --prefix 'bronze/nyc_tlc'
```

**Output:** 12 object Parquet và một object lookup dưới
`s3://lakehouse/bronze/nyc_tlc/`.

**Gate:** manifest có 13 dòng, không có `failed`.

```powershell
$m = Import-Csv .\data\metadata\ingestion_manifest.csv
$m.Count
$m | Group-Object status | Select-Object Name,Count
$m | Where-Object status -eq 'failed' | Format-List source_file,error
```

## 4. Task 4 - Build Silver canonical Parquet và Iceberg

### Input

- 13 object trong `s3://lakehouse/bronze/nyc_tlc/`.
- `.env` có `ICEBERG_CATALOG_URI` và `ICEBERG_WAREHOUSE`.
- Python packages `pyarrow`, `pyiceberg`, `s3fs`.

### Code thực hiện

File thực thi là `src/silver/build_silver.py`. Mapping nguồn được cố định:

```python
SOURCE_TO_SILVER = {
    "VendorID": "vendor_id",
    "tpep_pickup_datetime": "pickup_datetime",
    "tpep_dropoff_datetime": "dropoff_datetime",
    "PULocationID": "pu_location_id",
    "DOLocationID": "do_location_id",
    "fare_amount": "fare_amount",
    "total_amount": "total_amount",
}
```

Script thêm các cột kỹ thuật:

```text
source_month
source_file
pipeline_run_id
ingestion_ts
source_checksum
```

Sau đó tạo Arrow table và append vào `silver.yellow_trips`:

```python
from pyiceberg.catalog import Catalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import assign_fresh_schema_ids
from pyiceberg.transforms import IdentityTransform

iceberg_schema_with_field_ids = assign_fresh_schema_ids(
    Catalog._convert_schema_if_needed(canonical.schema, 2)
)
source_month_id = iceberg_schema_with_field_ids.find_field("source_month").field_id
partition_spec = PartitionSpec(
    PartitionField(
        source_id=source_month_id,
        field_id=1000,
        transform=IdentityTransform(),
        name="source_month",
    )
)
table = catalog.create_table(
    "silver.yellow_trips",
    schema=iceberg_schema_with_field_ids,
    location="s3://lakehouse/iceberg/silver/yellow_trips",
    partition_spec=partition_spec,
)
if table.current_snapshot() is None:
    table.append(canonical, snapshot_properties={"pipeline_run_id": run_id})
else:
    table.dynamic_partition_overwrite(
        canonical,
        snapshot_properties={"pipeline_run_id": run_id, "source_month": source_month},
    )
```

`iceberg_schema_with_field_ids` is created by `build_silver.py` from the
Arrow schema before the partition spec is built. This is required because
Parquet source files do not carry Iceberg field IDs. Re-running a month uses
`dynamic_partition_overwrite` so the month is replaced rather than duplicated.

### Chạy thật

```powershell
.\.venv\Scripts\python.exe .\src\silver\build_silver.py `
  --bucket lakehouse `
  --bronze-prefix 'bronze/nyc_tlc' `
  --output-dir '.\data\silver\latest'
```

### Output

- `data/silver/latest/yellow_trips_2024-01.parquet` ... `-12.parquet`.
- `data/silver/latest/taxi_zone_lookup.csv`.
- `data/silver/latest/silver_manifest.csv`.
- Iceberg table `silver.yellow_trips` trong MinIO warehouse.
- Iceberg catalog SQLite tại `iceberg_catalog.db`.

### Smoke test không ghi Iceberg

```powershell
.\.venv\Scripts\python.exe .\src\silver\build_silver.py `
  --source-dir 'D:\DataPlatform\nyc-tlc-data\source' `
  --output-dir '.\data\silver\smoke' `
  --skip-iceberg
```

Smoke test vẫn ghi Parquet local nhưng không tạo snapshot Iceberg.

### Gate

`SILVER_GATE=PASS months=12` và `silver_manifest.csv` không có `failed`.

## 5. Task 5 - Data Quality và reconciliation

### Input

`data/silver/latest/yellow_trips_*.parquet`.

### Code

File `src/quality/run_quality.py` dùng PyArrow Dataset để kiểm tra:

```python
total_rows = dataset.count_rows()
pickup_nulls = dataset.count_rows(
    filter=ds.field("pickup_datetime").is_null()
)
negative_fare = dataset.count_rows(
    filter=ds.field("fare_amount") < 0
)
reversed_times = dataset.count_rows(
    filter=ds.field("pickup_datetime") > ds.field("dropoff_datetime")
)
```

### Chạy

```powershell
.\.venv\Scripts\python.exe .\src\quality\run_quality.py `
  --silver-dir '.\data\silver\latest' `
  --report '.\data\metadata\dq_report.json' `
  --max-null-rate 0.01
```

### Output/gate

- `data/metadata/dq_report.json`.
- `DQ_GATE=PASS`.
- Đủ 12 tháng và required columns.
- Null pickup/dropoff dưới 1%.
- `trip_distance` âm phải bằng 0.
- Fare/total âm được báo cáo theo tỷ lệ; bộ dữ liệu TLC có thể chứa refund/
  adjustment hợp lệ. Mặc định mỗi loại phải dưới 3%.
- Pickup sau dropoff được báo cáo; mặc định phải dưới 0,1%.

Các ngưỡng này là gate có thể kiểm soát bằng tham số, không tự ý xóa các dòng
anomaly. Muốn kiểm tra chặt hơn, giảm ngưỡng khi chạy:

```powershell
.\.venv\Scripts\python.exe .\src\quality\run_quality.py `
  --max-negative-fare-rate 0.03 `
  --max-negative-total-rate 0.03 `
  --max-reversed-time-rate 0.001
```

Nếu DQ fail, không load ClickHouse và không chạy dbt.

## 6. Task 6 - Load ClickHouse serving

### Input

12 Silver Parquet, lookup CSV và ClickHouse health 200.

### Code

File `scripts/load_clickhouse.py` tạo database/table bằng HTTP API:

```python
ch_request("CREATE DATABASE IF NOT EXISTS silver")
ch_request("CREATE TABLE IF NOT EXISTS silver.yellow_trips (...)")
ch_request("INSERT INTO silver.yellow_trips FORMAT Parquet", parquet_bytes)
```

### Chạy

```powershell
.\.venv\Scripts\python.exe .\scripts\load_clickhouse.py `
  --silver-dir '.\data\silver\latest' `
  --replace
```

### Kiểm tra

```powershell
curl.exe 'http://localhost:8123/?query=SELECT%20count()%20FROM%20silver.yellow_trips'
curl.exe 'http://localhost:8123/?query=SELECT%20source_month,count()%20FROM%20silver.yellow_trips%20GROUP%20BY%20source_month%20ORDER%20BY%20source_month'
```

**Output:** `silver.yellow_trips`, `silver.taxi_zone` và database `gold` sẵn sàng
cho dbt. Không load trực tiếp Bronze vào ClickHouse.

## 7. Task 7 - dbt Gold

### Input

ClickHouse tables `silver.yellow_trips` và `silver.taxi_zone`.

### Tạo profiles.yml

```powershell
Copy-Item .\dbt_nyc\profiles.yml.example .\dbt_nyc\profiles.yml
notepad .\dbt_nyc\profiles.yml
```

Giữ cấu hình local: host `localhost`, port `8123`, user `default`, schema
`gold`, `threads: 2`.

### Chạy dbt

```powershell
Set-Location .\dbt_nyc
dbt debug --profiles-dir .
dbt build --profiles-dir .
dbt test --profiles-dir .
dbt docs generate --profiles-dir .
```

`dbt build` tạo staging, `dim_date`, bốn dimension SCD Type 2
(`dim_zone`, `dim_payment_type`, `dim_rate_code`, `dim_vendor`),
`fct_daily_trips` và view `fct_trips`.

### Kiểm tra Gold

```powershell
curl.exe 'http://localhost:8123/?query=SHOW%20TABLES%20FROM%20gold'
curl.exe 'http://localhost:8123/?query=SELECT%20count()%20FROM%20gold.fct_daily_trips'
```

**Gate:** `dbt build` và `dbt test` đều pass.

## Gold model contract after Task 7

Task 7 now publishes five dimensions: `dim_date`, SCD2 `dim_zone`, SCD2
`dim_payment_type`, SCD2 `dim_rate_code` and SCD2 `dim_vendor`. It also publishes the
existing `fct_daily_trips` aggregate and the `fct_trips` transactional view.

`fct_trips` has one row per trip and is intentionally a view because the
machine has limited free disk space. For 2024 reports, filter
`dim_date.is_2024_reporting_period = 1`. The complete grain and key mapping
are documented in [`gold-models.md`](gold-models.md). Run
`dbt snapshot --select snap_dim_zone snap_dim_payment_type snap_dim_rate_code snap_dim_vendor`
when a zone, payment, rate or vendor reference changes; full `dbt build` also
includes all four snapshots in the DAG.

## 8. Task 8 - Power BI

### Chuẩn bị kết nối

1. Cài ClickHouse ODBC driver 64-bit nếu máy chưa có.
2. Mở **ODBC Data Sources (64-bit)**.
3. Tạo System DSN, ví dụ `NYC_TLC_CLICKHOUSE`.
4. Điền server `localhost`, native/ODBC port `9002`, database `gold`, user
   `default`, password theo `.env`.
5. Chọn **Test Connection**.

### Tạo model

1. Mở Power BI Desktop.
2. **Get data -> ODBC**.
3. Chọn DSN `NYC_TLC_CLICKHOUSE`.
4. Chọn `gold.fct_daily_trips`, `gold.dim_date`, `gold.dim_zone`.
5. Chọn **Import**.
6. Tạo relationships:
   - `dim_date[date_sk]` 1 -> * `fct_daily_trips[date_sk]`.
   - `dim_zone[zone_sk]` 1 -> * `fct_daily_trips[pickup_zone_sk]`.

### Measures DAX

```DAX
Trip Count = SUM(fct_daily_trips[trip_count])
Total Distance = SUM(fct_daily_trips[total_distance])
Total Fare Amount = SUM(fct_daily_trips[total_fare_amount])
Total Amount = SUM(fct_daily_trips[total_amount])
Average Fare = DIVIDE([Total Fare Amount], [Trip Count])
Average Distance = DIVIDE([Total Distance], [Trip Count])
```

### Dashboard tối thiểu

- Card: Trip Count, Total Amount, Average Fare.
- Line chart: date và Trip Count.
- Bar chart: taxi zone và Trip Count.
- Slicer: year, month, borough, service zone.

Validate KPI Power BI với truy vấn ClickHouse trước khi publish.

## 9. Chạy lại sau restart hoặc lỗi

### Restart bình thường

```powershell
.\scripts\start_services.ps1
Invoke-WebRequest -UseBasicParsing http://localhost:9000/minio/health/live
Invoke-WebRequest -UseBasicParsing http://localhost:8123/ping
```

### Retry ingestion

Chạy lại `ingest_landing.py`; object đúng checksum sẽ `skipped_existing`.

### Chạy lại Silver và ClickHouse

```powershell
.\.venv\Scripts\python.exe .\src\silver\build_silver.py `
  --output-dir '.\data\silver\run_002'

.\.venv\Scripts\python.exe .\src\quality\run_quality.py `
  --silver-dir '.\data\silver\run_002'

.\.venv\Scripts\python.exe .\scripts\load_clickhouse.py `
  --silver-dir '.\data\silver\run_002' --replace
```

Không xóa MinIO volume, Bronze object hoặc chạy dbt khi gate trước đó fail.

## 10. Checklist nghiệm thu

```text
[ ] Docker Desktop ready
[ ] MinIO API 9000 = 200
[ ] ClickHouse 8123 = 200
[ ] 12 Parquet + 1 lookup
[ ] Python dry-run = planned:13
[ ] Bronze manifest = 13 rows, no failed
[ ] Silver manifest = 12 succeeded
[ ] Iceberg table silver.yellow_trips exists
[ ] DQ_GATE=PASS
[ ] ClickHouse silver row count reconciled
[ ] dbt debug/build/test pass
[ ] gold.fct_daily_trips, gold.dim_date, gold.dim_zone exist
[ ] Power BI refresh and KPI validation pass
```
