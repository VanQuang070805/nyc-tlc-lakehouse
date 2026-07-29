# NYC TLC Lakehouse

> Local end-to-end data lakehouse cho dữ liệu **NYC TLC Yellow Taxi 2024**, từ
> file Parquet nguồn đến dashboard Power BI.

[![CI](https://github.com/VanQuang070805/nyc-tlc-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/VanQuang070805/nyc-tlc-lakehouse/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Docker](https://img.shields.io/badge/Docker-required-2496ED?logo=docker&logoColor=white)](https://www.docker.com/)

Đây là dự án data lakehouse local end-to-end cho dữ liệu NYC TLC Yellow Taxi
trong một năm. Pipeline dùng Python ingestion nhẹ thay Airbyte, nhưng vẫn giữ
MinIO, Apache Iceberg/PyIceberg, ClickHouse, dbt Core, Power BI và Docker.

![NYC TLC Lakehouse pipeline](docs/nyc-tlc-lakehouse-pipeline-sketch.png)

Ảnh trên là pipeline chính. Sơ đồ Mermaid có thể chỉnh sửa tại
[`docs/nyc-tlc-lakehouse-pipeline.mmd`](docs/nyc-tlc-lakehouse-pipeline.mmd).

## Mục lục

- [Luồng dữ liệu](#1-luồng-dữ-liệu)
- [Vai trò công cụ và endpoint](#3-thành-phần-và-cổng)
- [Yêu cầu trước khi cài](#yêu-cầu-trước-khi-cài)
- [Cài đặt](#4-cài-đặt-và-quick-start)
- [Chạy pipeline](#chạy-pipeline-đầy-đủ)
- [Cấu trúc repository](#5-cấu-trúc-repository)
- [Kiểm thử và acceptance checklist](#kiểm-thử-và-acceptance-checklist)
- [Khắc phục lỗi](#khắc-phục-lỗi)
- [Tài liệu chi tiết](#tài-liệu-chi-tiết)

## 1. Luồng dữ liệu

```text
12 Parquet tháng + taxi_zone_lookup.csv
        -> Python + boto3: validate, SHA-256, retry, manifest
        -> MinIO Bronze: s3://lakehouse/bronze/nyc_tlc/
        -> PyArrow/PyIceberg: chuẩn hóa và ghi Apache Iceberg Silver
        -> ClickHouse: analytical serving
        -> dbt Core: Gold models, tests, documentation
        -> Power BI: semantic model và dashboard
```

Sơ đồ Mermaid chỉnh sửa tại
[`docs/nyc-tlc-lakehouse-pipeline.mmd`](docs/nyc-tlc-lakehouse-pipeline.mmd).

## 2. Vì sao thay Airbyte bằng Python?

Airbyte phù hợp với nhiều connector và workload production, nhưng deployment
local của Airbyte tiêu thụ nhiều RAM so với máy cá nhân. Dataset của project đã
có sẵn ở ổ D và chỉ cần copy file vào MinIO, nên Python + boto3 có ít service
hơn, dễ debug và dễ retry theo từng file.

Thay đổi chỉ nằm ở cạnh ingestion:

- Python chịu trách nhiệm source -> Bronze, checksum, manifest và retry.
- Apache Iceberg vẫn quản lý table format, metadata, snapshot và partition.
- PyIceberg/PyArrow vẫn xử lý Bronze -> Silver.
- ClickHouse, dbt và Power BI vẫn giữ nguyên vai trò.

Airbyte hiện có trên máy có thể để lại để tham khảo; pipeline này không cần
Airbyte UI, HTTP source server hoặc Airbyte job ID.

## 3. Thành phần và cổng

| Thành phần | Vai trò | Cổng/đường dẫn |
| --- | --- | --- |
| Python venv | Chạy ingestion và các script local | `D:\DataPlatform\nyc-lakehouse\.venv` |
| MinIO S3 API | Nhận/đọc object Bronze và Iceberg data | `http://localhost:9000` |
| MinIO Console | Xem bucket/object bằng trình duyệt | `http://localhost:9001` |
| ClickHouse HTTP | SQL serving và health check | `http://localhost:8123` |
| Apache Iceberg | Table format cho Silver | MinIO + catalog config |
| dbt Core | Gold SQL models và tests | `dbt_nyc/` |
| Power BI | Consumption layer | Desktop |

Port 9000 là API; port 9001 chỉ là Console. Python chạy trên host nên dùng
`localhost`. Chỉ client trong Docker network mới dùng `minio:9000`.

## Yêu cầu trước khi cài

### Phần mềm

- Windows 10/11 64-bit và PowerShell.
- Docker Desktop chạy Linux containers.
- Python 3.11 hoặc mới hơn.
- Git.
- Power BI Desktop và ClickHouse ODBC Driver 64-bit nếu cần làm BI.

### Dữ liệu và dung lượng

- Khuyến nghị còn ít nhất **15 GB**, tốt hơn là 20–30 GB trên ổ D.
- Source mặc định: `D:\DataPlatform\nyc-tlc-data\source`.
- Source gồm 12 file `yellow_tripdata_2024-01.parquet` đến
  `yellow_tripdata_2024-12.parquet` và một `taxi_zone_lookup.csv`.

Preflight sẽ chặn full run khi ổ D còn dưới 15 GB. Không bỏ qua kiểm tra này
nếu chưa hiểu rõ dung lượng Bronze, Silver và ClickHouse sẽ sử dụng.

## 4. Cài đặt và Quick start

### 4.1. Clone repository và tạo virtual environment

Chạy trong PowerShell tại root repo:

```powershell
Set-Location -LiteralPath 'D:\DataPlatform'
if (-not (Test-Path -LiteralPath 'nyc-lakehouse')) {
    git clone https://github.com/VanQuang070805/nyc-tlc-lakehouse.git
}
Set-Location -LiteralPath 'D:\DataPlatform\nyc-lakehouse'

Set-ExecutionPolicy -Scope Process Bypass
if (-not (Test-Path -LiteralPath '.env')) {
    Copy-Item .env.example .env
}
if (-not (Test-Path -LiteralPath '.venv\Scripts\python.exe')) {
    py -3.11 -m venv .venv
}
.\.venv\Scripts\Activate.ps1
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Nếu repository đã clone, dùng `git pull origin main` thay cho `git clone`.

### 4.2. Cấu hình `.env`

Mở `.env`, điền password MinIO thực tế và kiểm tra source path:

```powershell
notepad .env
```

Các dòng quan trọng:

```dotenv
SOURCE_DIR=D:/DataPlatform/nyc-tlc-data/source
MINIO_ENDPOINT_HOST=http://localhost:9000
MINIO_API_PORT=9000
MINIO_CONSOLE_PORT=9001
MINIO_BUCKET=lakehouse
CLICKHOUSE_HOST=localhost
CLICKHOUSE_HTTP_PORT=8123
CLICKHOUSE_NATIVE_PORT=9002
BRONZE_PREFIX=bronze/nyc_tlc
ICEBERG_CATALOG_URI=sqlite:///D:/DataPlatform/nyc-lakehouse/iceberg_catalog.db
ICEBERG_WAREHOUSE=s3://lakehouse/iceberg
DATA_YEAR=2024
```

Không commit `.env`. Nếu MinIO volume đã tồn tại, password trong `.env` phải
khớp password lúc volume được khởi tạo.

### 4.3. Khởi động MinIO và ClickHouse

```powershell
.\scripts\start_services.ps1
```

Kiểm tra health trước khi upload:

```powershell
Invoke-WebRequest -UseBasicParsing http://localhost:9000/minio/health/live
Invoke-WebRequest -UseBasicParsing http://localhost:8123/ping
```

Mở [MinIO Console](http://localhost:9001) để xem bucket/object.

### 4.4. Inventory và dry-run

```powershell
.\scripts\inventory_sources.ps1 -SourceDir 'D:\DataPlatform\nyc-tlc-data\source'
.\.venv\Scripts\python.exe .\scripts\ingest_landing.py `
  --source-dir 'D:\DataPlatform\nyc-tlc-data\source' --dry-run
```

Output mong đợi: đúng 12 Parquet + 1 lookup và 13 dòng `PLANNED`.

### 4.5. Upload Bronze

Nếu dry-run pass, upload thật:

```powershell
.\scripts\run_pipeline.ps1 -SourceDir 'D:\DataPlatform\nyc-tlc-data\source'
```

Xác nhận output:

```powershell
Import-Csv .\data\metadata\ingestion_manifest.csv |
  Group-Object status | Select-Object Name,Count
```

Gate Bronze là đủ 13 dòng và không có `failed`. Xem thêm hướng dẫn chi tiết
tại [`docs/ingestion-python.md`](docs/ingestion-python.md).

Hướng dẫn thao tác đầy đủ từ ingestion đến BI, bao gồm mã Python, input/output/gate,
các URL cần mở và cách chạy từng task, nằm trong
[`docs/end-to-end.md`](docs/end-to-end.md).

## Chạy pipeline đầy đủ

Sau khi Bronze gate pass và ổ D còn đủ dung lượng, chạy:

```powershell
.\scripts\run_pipeline.ps1 `
  -SourceDir 'D:\DataPlatform\nyc-tlc-data\source' `
  -Full
```

Lệnh này chạy tuần tự và dừng tại gate đầu tiên bị lỗi:

```text
preflight -> inventory -> Python Bronze -> Silver/Iceberg -> DQ
-> ClickHouse serving -> dbt debug/build/test
```

Power BI không tự refresh. Sau khi lệnh trên pass, thực hiện kết nối ODBC,
load Gold, tạo relationships/measures và refresh theo
[`powerbi/README.md`](powerbi/README.md).

Nếu cần debug từng tầng, chạy riêng các script trong
[`docs/end-to-end.md`](docs/end-to-end.md) thay vì chạy lại toàn bộ pipeline.

## 5. Cấu trúc repository

- `config/`: source manifest, Iceberg config mẫu và inventory.
- `data/`: mount points local; dữ liệu thật và metadata run bị Git ignore.
- `ingestion/python/`: mô tả Python ingestion.
- `scripts/ingest_landing.py`: chương trình upload idempotent vào Bronze.
- `scripts/run_pipeline.ps1`: preflight -> inventory -> ingestion; thêm `-Full`
  để chạy tiếp Silver -> DQ -> ClickHouse -> dbt.
- `scripts/start_services.ps1`: khởi động MinIO và ClickHouse nhẹ.
- `src/silver/`: boundary cho Bronze -> Iceberg Silver.
- `src/quality/`: DQ và reconciliation boundary.
- `src/governance/`: contract, lineage và secrets rules.
- `src/monitoring/`: run manifest và health evidence.
- `dbt_nyc/`: dbt staging, marts, schema và tests.
- `docs/`: architecture, contract, runbook, ingestion guide, end-to-end guide và
  sơ đồ.
- `powerbi/`: hướng dẫn semantic model và dashboard.
- `tests/`: repository contract và ingestion tests.

## 6. Manifest và idempotency

Mỗi run tạo `pipeline_run_id`. Với mỗi file, script tính SHA-256 trước khi
upload và ghi các trường `source_month`, `source_file`, `size_bytes`,
`row_count`, `source_sha256`, `target_key`, `status` và `error`.

Nếu object đã có cùng checksum và kích thước, trạng thái là
`skipped_existing`. Vì vậy chạy lại sau lỗi mạng không tạo duplicate và không
cần xóa toàn bộ bucket. Chỉ dùng `--force` khi đã xác nhận file nguồn được
thay thế có chủ đích.

## 7. Tiến độ triển khai 8 tuần

1. Tuần 1: repo, `.env`, Docker, source inventory.
2. Tuần 2: Python ingestion pilot và checksum.
3. Tuần 3: backfill 12 tháng và Bronze gate.
4. Tuần 4: Silver Iceberg, schema và partition.
5. Tuần 5: DQ, quarantine và reconciliation.
6. Tuần 6: ClickHouse serving.
7. Tuần 7: dbt Gold, tests và documentation.
8. Tuần 8: Power BI, demo, báo cáo và vận hành.

Input/output/gate của từng tuần nằm trong
[`docs/end-to-end.md`](docs/end-to-end.md) và
[`docs/runbook.md`](docs/runbook.md).

## Kiểm thử và acceptance checklist

Chạy unit/contract tests:

```powershell
.\.venv\Scripts\python.exe -m pytest -q
```

Kiểm tra cú pháp các executable scripts:

```powershell
.\.venv\Scripts\python.exe -m compileall -q scripts src tests
.\.venv\Scripts\python.exe .\src\silver\build_silver.py --help
.\.venv\Scripts\python.exe .\src\quality\run_quality.py --help
.\.venv\Scripts\python.exe .\scripts\load_clickhouse.py --help
```

Checklist nghiệm thu end-to-end:

- [ ] MinIO API `9000` và ClickHouse `/ping` trả HTTP 200.
- [ ] Inventory có 12 Parquet + 1 lookup.
- [ ] Bronze manifest có 13 dòng và không có `failed`.
- [ ] Silver manifest có 12 dòng `succeeded` và `SILVER_GATE=PASS`.
- [ ] `DQ_GATE=PASS` và có `dq_report.json`.
- [ ] ClickHouse row count khớp Silver.
- [ ] `dbt debug`, `dbt build`, `dbt test` pass.
- [ ] Power BI refresh và KPI validation pass.

## Khắc phục lỗi

| Lỗi | Nguyên nhân thường gặp | Cách xử lý |
| --- | --- | --- |
| `Cannot find path` | Chạy ngoài root repo hoặc sai ổ D | `Set-Location D:\DataPlatform\nyc-lakehouse`, rồi kiểm tra `Get-Location` |
| `KeyError: MINIO_*` | Chưa tạo hoặc chưa nạp `.env` | Copy `.env.example` thành `.env`, điền credential |
| `403 AccessDenied` | Sai MinIO credential hoặc bucket policy | Đối chiếu `.env` với Console; không tự đổi password volume |
| MinIO không kết nối | Container chưa chạy hoặc sai port | Chạy `start_services.ps1`, kiểm tra port 9000 |
| ClickHouse `/ping` fail | ClickHouse chưa ready | Chờ container healthy rồi thử lại port 8123 |
| DQ fail | Thiếu tháng, thiếu cột hoặc anomaly vượt ngưỡng | Đọc `dq_report.json`, giữ Bronze/Silver và sửa nguyên nhân |
| dbt fail | Thiếu `profiles.yml` hoặc thiếu bảng Silver | Copy profile example, chạy `dbt debug`, kiểm tra database `silver` |
| Airbyte 503/504 | Airbyte local quá nặng hoặc database recovery | Pipeline này không phụ thuộc Airbyte; chỉ chạy Python + MinIO + ClickHouse |
| Thiếu dung lượng | Ổ D dưới 15 GB | Dừng full run và giải phóng dung lượng; không xóa volume tùy tiện |

Khi một bước lỗi, không xóa toàn bộ bucket hoặc volume. Đọc manifest/report,
sửa đúng nguyên nhân và chạy lại bước đó. Bronze được coi là immutable; retry
được bảo vệ bằng checksum.

## Tài liệu chi tiết

- [End-to-end implementation guide](docs/end-to-end.md): input/output, nơi chạy,
  code, URL và gate từ ingestion đến BI.
- [Python ingestion guide](docs/ingestion-python.md): checksum, manifest,
  idempotency và retry.
- [Operating runbook](docs/runbook.md): restart, recovery và full run.
- [Architecture](docs/architecture.md): ranh giới các tầng và công cụ.
- [Data contract](docs/data_contract.md): schema, invariant và release gate.
- [Power BI guide](powerbi/README.md): ODBC, relationships, DAX và dashboard.
- [GitHub repository](https://github.com/VanQuang070805/nyc-tlc-lakehouse): mã nguồn
  và lịch sử thay đổi.

## Trạng thái dự án

Python ingestion, Silver, DQ, ClickHouse loader và dbt Gold đã có executable
implementation trong repo. Power BI là thao tác cấu hình/thực thi trên máy
người dùng theo [`powerbi/README.md`](powerbi/README.md). Không coi việc object
đã nằm trong MinIO là đồng nghĩa với việc toàn bộ lakehouse đã hoàn thành; phải
có Silver, DQ, serving, dbt và BI evidence.
