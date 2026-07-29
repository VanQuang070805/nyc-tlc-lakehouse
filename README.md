# NYC TLC Lakehouse

Đây là dự án data lakehouse local end-to-end cho dữ liệu NYC TLC Yellow Taxi
trong một năm. Pipeline dùng Python ingestion nhẹ thay Airbyte, nhưng vẫn giữ
MinIO, Apache Iceberg/PyIceberg, ClickHouse, dbt Core, Power BI và Docker.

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

## 4. Quick start

Chạy trong PowerShell tại root repo:

```powershell
Set-Location -LiteralPath 'D:\DataPlatform\nyc-lakehouse'
if (-not (Test-Path -LiteralPath '.env')) {
    Copy-Item .env.example .env
}
Set-ExecutionPolicy -Scope Process Bypass
if (-not (Test-Path -LiteralPath '.venv\Scripts\python.exe')) {
    py -3.11 -m venv .venv
}
.\.venv\Scripts\Activate.ps1
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\scripts\start_services.ps1
```

Điền credential MinIO và source path trong `.env`, sau đó kiểm tra trước khi
upload:

```powershell
.\scripts\inventory_sources.ps1 -SourceDir 'D:\DataPlatform\nyc-tlc-data\source'
.\.venv\Scripts\python.exe .\scripts\ingest_landing.py `
  --source-dir 'D:\DataPlatform\nyc-tlc-data\source' --dry-run
```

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

## 8. Trạng thái trung thực

Python ingestion, Silver, DQ, ClickHouse loader và dbt Gold đã có executable
implementation trong repo. Power BI là thao tác cấu hình/thực thi trên máy
người dùng theo [`powerbi/README.md`](powerbi/README.md). Không coi việc object
đã nằm trong MinIO là đồng nghĩa với việc toàn bộ lakehouse đã hoàn thành; phải
có Silver, DQ, serving, dbt và BI evidence.
