# Python ingestion

Đây là ingestion chính thức của dự án. Airbyte không còn nằm trong đường chạy
pipeline. Python chạy trên host Windows, đọc file từ ổ D và ghi object vào
MinIO qua S3-compatible API.

Hướng dẫn đầy đủ, có input/output, vị trí chạy lệnh, điều kiện trước/sau và
cách retry nằm tại [`docs/ingestion-python.md`](../../docs/ingestion-python.md).

## Lệnh nhanh

Chạy PowerShell tại `D:\DataPlatform\nyc-lakehouse`:

```powershell
Set-ExecutionPolicy -Scope Process Bypass
.\.venv\Scripts\Activate.ps1
.\scripts\start_services.ps1
.\scripts\run_pipeline.ps1 -DryRun
.\scripts\run_pipeline.ps1
```

`-DryRun` chỉ kiểm tra 13 file và ghi manifest trạng thái `planned`; lệnh cuối
mới upload vào `s3://lakehouse/bronze/nyc_tlc/`.

## Ranh giới trách nhiệm

- Python ingestion: source -> MinIO Bronze, checksum, manifest, retry.
- PyArrow/PyIceberg: Bronze -> Apache Iceberg Silver ở bước kế tiếp.
- ClickHouse: serving SQL.
- dbt Core: Gold models, tests và documentation.
- Power BI: semantic model và dashboard.

