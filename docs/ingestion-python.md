# Python ingestion: hướng dẫn end-to-end cho người mới

## 1. Mục tiêu và bản chất

Ingestion là bước **đưa dữ liệu nguồn vào vùng Bronze** mà chưa thay đổi nội
dung bản ghi. Trong phiên bản nhẹ này, Python thay Airbyte:

```text
13 source files trên ổ D
        -> Python + boto3
        -> MinIO S3 API
        -> s3://lakehouse/bronze/nyc_tlc/<source_file>
        -> data/metadata/ingestion_manifest.csv
```

Python không thay Apache Iceberg. Iceberg vẫn là table format cho Silver; bước
Silver đọc Bronze sau khi ingestion đã pass. Python ingestion cũng không phải
dbt và không tạo Gold.

## 2. Input, output và các cổng kiểm soát

### Input bắt buộc

| Input | Giá trị của project | Dùng để làm gì |
| --- | --- | --- |
| Source directory | `D:\DataPlatform\nyc-tlc-data\source` | Đọc 12 Parquet + 1 CSV |
| Monthly files | `yellow_tripdata_2024-01.parquet` ... `-12.parquet` | Dữ liệu Yellow Taxi |
| Lookup | `taxi_zone_lookup.csv` hoặc `taxi_zone.csv` | Bảng zone tham chiếu |
| MinIO API | `http://localhost:9000` | Endpoint S3 để Python upload |
| MinIO Console | `http://localhost:9001` | Giao diện kiểm tra bằng mắt, không phải endpoint upload |
| Bucket | `lakehouse` | Object bucket |
| Bronze prefix | `bronze/nyc_tlc` | Vùng raw immutable |
| Credentials | `.env` | Quyền truy cập MinIO local |

### Output sau khi thành công

- Đúng 13 object dưới `s3://lakehouse/bronze/nyc_tlc/`.
- Mỗi object có metadata `sha256`, `source-month`, `source-file` và
  `pipeline-run-id`.
- File manifest local tại `data/metadata/ingestion_manifest.csv`.
- Mỗi dòng manifest có kích thước, số bản ghi (nếu đọc được), checksum, trạng
  thái và lỗi cụ thể.
- Exit code `0` nếu tất cả file `uploaded` hoặc `skipped_existing`; exit code
  `1` nếu có file `failed`.

### Gate để được đi tiếp

Chỉ bắt đầu bước Silver khi manifest có đủ 13 dòng và không có trạng thái
`failed`. Nếu có lỗi, giữ nguyên các object đã thành công, sửa nguyên nhân rồi
chạy lại; script sẽ bỏ qua object có cùng checksum.

## 3. Vì sao dùng port 9000 chứ không phải 9001?

MinIO có hai cổng:

- `9000`: S3 API. Python/boto3, PyIceberg và các client đọc/ghi dữ liệu dùng
  cổng này.
- `9001`: MinIO Console. Người dùng mở trình duyệt để xem bucket/object và
  quản trị; đây không phải S3 API endpoint.

Vì Python chạy trực tiếp trên Windows nên dùng `http://localhost:9000`. Không
cần `host.docker.internal` trong bước này. Tên `minio:9000` chỉ dùng khi một
container khác cùng Docker network gọi MinIO.

## 4. Chuẩn bị một lần

### 4.1 Mở PowerShell đúng thư mục

Mở PowerShell, chạy:

```powershell
Set-Location -LiteralPath 'D:\DataPlatform\nyc-lakehouse'
```

Nếu lệnh báo không tìm thấy thư mục, không chạy tiếp; phải sửa đúng đường dẫn
repo trước.

### 4.2 Tạo hoặc kiểm tra `.env`

`.env` là file local chứa mật khẩu và không được commit:

```powershell
if (-not (Test-Path -LiteralPath '.env')) {
    Copy-Item -LiteralPath '.env.example' -Destination '.env'
}
notepad .env
```

Các dòng tối thiểu cần có:

```dotenv
SOURCE_DIR=D:/DataPlatform/nyc-tlc-data/source
MINIO_ROOT_USER=minioadmin
MINIO_ROOT_PASSWORD=change-this-password
MINIO_ENDPOINT_HOST=http://localhost:9000
MINIO_API_PORT=9000
MINIO_BUCKET=lakehouse
MINIO_REGION=us-east-1
BRONZE_PREFIX=bronze/nyc_tlc
INGESTION_MANIFEST_PATH=data/metadata/ingestion_manifest.csv
DATA_YEAR=2024
```

Nếu MinIO đang chạy bằng user/password khác, phải dùng đúng cặp credential của
MinIO. Không đổi password trong `.env` một cách tùy ý sau khi volume MinIO đã
được tạo; password thực tế của volume là password lúc MinIO được khởi tạo.

### 4.3 Kiểm tra Python environment

```powershell
if (-not (Test-Path -LiteralPath '.venv\Scripts\python.exe')) {
    py -3.11 -m venv .venv
}
Set-ExecutionPolicy -Scope Process Bypass
.\.venv\Scripts\Activate.ps1
.\.venv\Scripts\python.exe --version
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Kết quả mong đợi là Python 3.11.x và các package `boto3`, `python-dotenv`,
`pyarrow`, `pyiceberg` import được.

### 4.4 Khởi động service nhẹ

Chạy tại root repo:

```powershell
.\scripts\start_services.ps1
```

Script chỉ khởi động MinIO và ClickHouse trong `docker-compose.yml`; không cần
Airbyte. Kiểm tra API:

```powershell
Invoke-WebRequest -UseBasicParsing http://localhost:9000/minio/health/live
Invoke-WebRequest -UseBasicParsing http://localhost:8123/ping
```

Cả hai phải trả HTTP `200`. Mở `http://localhost:9001` chỉ khi muốn kiểm tra
object bằng giao diện MinIO Console.

## 5. Kiểm tra source trước khi upload

### 5.1 Inventory bằng PowerShell

```powershell
.\scripts\inventory_sources.ps1 `
  -SourceDir 'D:\DataPlatform\nyc-tlc-data\source'
```

**Input:** thư mục source.

**Output:** `config/source_inventory.csv` và bảng 12 Parquet + lookup trên màn
hình. Nếu không đúng 12 Parquet hoặc thiếu lookup, dừng tại đây.

### 5.2 Dry-run bằng Python

```powershell
.\.venv\Scripts\python.exe .\ingestion\python\ingest_landing.py `
  --source-dir 'D:\DataPlatform\nyc-tlc-data\source' `
  --bucket lakehouse `
  --prefix 'bronze/nyc_tlc' `
  --dry-run
```

**Dry-run làm gì:** đọc tên file, tính checksum, đọc metadata Parquet để lấy
row count, kiểm tra CSV và ghi manifest; không gọi upload và không sửa object
trên MinIO.

**Output:** 13 dòng `PLANNED`, `RUN_ID=...`, và manifest tại
`data/metadata/ingestion_manifest.csv`.

## 6. Upload thật vào Bronze

Sau khi dry-run pass, chạy đúng lệnh sau tại root repo:

```powershell
.\.venv\Scripts\python.exe .\ingestion\python\ingest_landing.py `
  --source-dir 'D:\DataPlatform\nyc-tlc-data\source' `
  --bucket lakehouse `
  --prefix 'bronze/nyc_tlc'
```

Script thực hiện tuần tự:

1. Tìm đúng tên 12 tháng theo `DATA_YEAR`.
2. Tìm đúng một file `taxi_zone*.csv`.
3. Tính SHA-256 và kích thước từng file.
4. Tạo bucket `lakehouse` nếu bucket chưa tồn tại và credential có quyền.
5. Gọi S3 API tại port 9000 để upload.
6. Nếu object đã có cùng size + checksum, đặt `skipped_existing` và không upload
   lại.
7. Nếu object tồn tại nhưng checksum khác, đặt `uploaded_replaced` sau khi
   upload bản mới. Việc này được ghi trong manifest; không tự ý xóa các prefix
   khác.
8. Ghi manifest atomically để manifest không bị dang dở nếu PowerShell bị dừng.

Không dùng Airbyte UI, không chạy `python -m http.server`, không dùng URL
`http://localhost:8000` trong luồng này.

## 7. Kiểm tra kết quả bằng MinIO Console

1. Mở trình duyệt tại `http://localhost:9001`.
2. Đăng nhập bằng `MINIO_ROOT_USER` và `MINIO_ROOT_PASSWORD` trong `.env`.
3. Chọn **Buckets**.
4. Chọn bucket **lakehouse**.
5. Mở prefix **bronze** rồi **nyc_tlc**.
6. Kiểm tra có 13 object: 12 `yellow_tripdata_2024-MM.parquet` và một
   `taxi_zone_lookup.csv` (tên thực tế có thể là `taxi_zone.csv`).
7. Không cần mở object để chỉnh sửa; Bronze phải được coi là immutable.

Kiểm tra bằng file manifest:

```powershell
Import-Csv .\data\metadata\ingestion_manifest.csv |
  Select-Object source_month,source_file,size_bytes,row_count,status,source_sha256 |
  Format-Table -AutoSize
```

Kiểm tra số dòng phải là 13 và trạng thái chỉ thuộc `uploaded` hoặc
`skipped_existing`:

```powershell
$m = Import-Csv .\data\metadata\ingestion_manifest.csv
$m.Count
$m | Group-Object status | Select-Object Name,Count
```

## 8. Retry một file bị lỗi

Không xóa bucket, không xóa toàn bộ Bronze và không chạy lại Airbyte. Đọc cột
`error` trong manifest:

```powershell
Import-Csv .\data\metadata\ingestion_manifest.csv |
  Where-Object status -eq 'failed' |
  Format-List source_file,error
```

Sửa nguyên nhân (MinIO chưa chạy, sai password, hết dung lượng hoặc file đang
bị khóa), rồi chạy lại lệnh ingestion. File thành công sẽ là
`skipped_existing`; file lỗi sẽ được thử lại.

`--force` chỉ dùng khi đã xác nhận file nguồn thực sự được thay thế:

```powershell
.\.venv\Scripts\python.exe .\ingestion\python\ingest_landing.py `
  --source-dir 'D:\DataPlatform\nyc-tlc-data\source' --force
```

## 9. Chạy bằng entry point toàn pipeline

Lệnh này chạy preflight, inventory và ingestion:

```powershell
.\scripts\run_pipeline.ps1 `
  -SourceDir 'D:\DataPlatform\nyc-tlc-data\source' `
  -DryRun
```

Khi dry-run pass, bỏ `-DryRun` để upload thật:

```powershell
.\scripts\run_pipeline.ps1 `
  -SourceDir 'D:\DataPlatform\nyc-tlc-data\source'
```

Sau gate Bronze, pipeline tiếp tục theo thứ tự: Silver Iceberg -> DQ và
reconciliation -> ClickHouse serving -> `dbt build`/`dbt test` -> Power BI.
Các bước đó không bị thay đổi bởi việc Airbyte được thay bằng Python.

## 10. Các lỗi thường gặp

| Lỗi | Nguyên nhân | Cách xử lý |
| --- | --- | --- |
| `Source directory does not exist` | Sai đường dẫn `D:` | Kiểm tra `Test-Path` và truyền `--source-dir` |
| `Missing expected source files` | Thiếu hoặc sai tên tháng | Đổi tên đúng `yellow_tripdata_2024-MM.parquet` |
| `No taxi zone lookup CSV found` | Thiếu lookup | Đặt `taxi_zone_lookup.csv` hoặc `taxi_zone.csv` vào source |
| `Could not connect to endpoint URL` | MinIO chưa chạy hoặc sai port | Chạy `start_services.ps1`, kiểm tra port 9000 |
| `MinIO credentials are missing` | `.env` thiếu key/password | Bổ sung cặp `MINIO_ROOT_*` |
| `No permission to access bucket` | Sai credential hoặc policy | Đăng nhập Console kiểm tra user/bucket |
| `failed` sau upload một phần | Một file lỗi giữa chừng | Đọc manifest, sửa nguyên nhân, chạy lại |
| Airbyte 503/504 | Airbyte là service nặng, không còn là dependency | Bỏ qua Airbyte; chỉ chạy MinIO, ClickHouse và Python |

## 11. Kế hoạch 8 tuần sau khi đổi ingestion

| Tuần | Việc chính | Input | Output/gate |
| --- | --- | --- | --- |
| 1 | Chuẩn bị repo, `.env`, Docker, source inventory | Repo + 13 source files | Preflight và inventory pass |
| 2 | Python ingestion pilot | 1 tháng + lookup | Bronze pilot, checksum và manifest đúng |
| 3 | Backfill đủ 12 tháng | 13 source files | 13 Bronze objects, không có `failed` |
| 4 | Silver Iceberg | Bronze + contract | Table, schema, partition và snapshot |
| 5 | DQ, quarantine, reconciliation | Silver + manifest | Báo cáo null/duplicate/range/count pass |
| 6 | ClickHouse serving | Silver/Gold contract | SQL views/tables và health pass |
| 7 | dbt Gold | ClickHouse source | `dbt build` và `dbt test` pass |
| 8 | Power BI, tài liệu, demo | Gold + DQ evidence | Dashboard, lineage, runbook và retrospective |

Mỗi tuần phải lưu input, output, lệnh đã chạy, thời điểm, số dòng và lỗi. Đây
là bằng chứng giúp giải thích pipeline như một báo cáo dự án chứ không chỉ là
một thư mục chứa file.
