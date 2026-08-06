# NYC TLC Lakehouse — Pipeline Runbook

## 1. Mục tiêu

~~~text
Source local -> Python ingestion -> Bronze raw MinIO
-> Python cleaning -> Silver Apache Iceberg MinIO
-> dbt star schema -> Gold Iceberg MinIO
-> ClickHouse external views -> Power BI
~~~

Gold gồm: dim_date, dim_zone, dim_vendor, dim_rate_code, dim_payment và
fact_trip.

## 2. Chuẩn bị

Mở PowerShell hoặc terminal của Antigravity:

~~~powershell
Set-Location D:\DataPlatform\nyc-lakehouse
Set-ExecutionPolicy -Scope Process Bypass
.\.venv\Scripts\Activate.ps1
python --version
.\.venv\Scripts\dbt.exe --version
~~~

Nếu chưa có virtual environment:

~~~powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
~~~

## 3. Khởi động service

~~~powershell
.\scripts\start_services.ps1
docker ps
Invoke-WebRequest -UseBasicParsing http://localhost:9000/minio/health/live
Invoke-WebRequest -UseBasicParsing http://localhost:8123/ping
~~~

Expected: MinIO API HTTP 200, ClickHouse trả Ok., MinIO Console ở
http://localhost:9001 và ClickHouse ở http://localhost:8123.

## 4. Kiểm tra source

Source phải nằm ở D:\DataPlatform\nyc-tlc-data\source.

~~~powershell
.\scripts\inventory_sources.ps1 -SourceDir D:\DataPlatform\nyc-tlc-data\source -Output config\source_inventory.csv
~~~

Cần có đúng 12 file yellow_tripdata_2024-01.parquet đến
yellow_tripdata_2024-12.parquet và taxi_zone_lookup.csv với các cột
LocationID, Borough, Zone, service_zone.

## 5. Reset tùy chọn

Chỉ dùng khi rebuild từ đầu. Source local không bị xóa.

Xem trước:

~~~powershell
.\.venv\Scripts\python.exe .\scripts\reset_layers.py --layer all --include-bronze
~~~

Xóa sau khi kiểm tra PLAN:

~~~powershell
.\.venv\Scripts\python.exe .\scripts\reset_layers.py --layer all --include-bronze --confirm
~~~

Phạm vi: bronze/nyc_tlc/, iceberg/bronze/, iceberg/silver/, iceberg/gold/,
iceberg/gold_v2/ và iceberg/gold_ext/.

## 6. Bước 1 — ingestion vào Bronze

~~~powershell
$env:NYC_REBUILD_RUN_ID = 'rebuild-20260806-01'
.\.venv\Scripts\python.exe .\ingestion\python\ingest_landing.py --source-dir D:\DataPlatform\nyc-tlc-data\source --bucket lakehouse --bronze-prefix bronze/nyc_tlc --manifest-path data\metadata\ingestion_manifest.csv --run-id $env:NYC_REBUILD_RUN_ID
~~~

Input: 12 Parquet và 1 CSV.

Output:

~~~text
s3://lakehouse/bronze/nyc_tlc/
data/metadata/ingestion_manifest.csv
~~~

Kiểm tra:

~~~powershell
Import-Csv data\metadata\ingestion_manifest.csv | Select-Object source_file,status,row_count,source_sha256
~~~

Gate: 13 file và không có status failed. Bronze chỉ là raw object trong MinIO.

## 7. Bước 2 — build Silver Iceberg

~~~powershell
.\.venv\Scripts\python.exe .\processing\silver\build_silver.py --bucket lakehouse --bronze-prefix bronze/nyc_tlc --run-id $env:NYC_REBUILD_RUN_ID --output-dir data\silver\latest
~~~

Silver sẽ chuẩn hóa tên và kiểu dữ liệu, xóa null bắt buộc, lọc phạm vi ngày,
yêu cầu pickup nhỏ hơn dropoff, xóa passenger/distance không hợp lệ, lọc giá
trị tiền âm và outlier, xóa trùng lặp, bỏ store_and_fwd_flag và Airport_fee,
join lookup theo pickup/dropoff LocationID và ghi Iceberg vào MinIO.

Output:

~~~text
silver.tlc_trips
silver.taxi_zone
s3://lakehouse/iceberg/silver/
data/silver/latest/silver_manifest.csv
~~~

Không được có latitude hoặc longitude.

## 8. Bước 3 — validate Silver

~~~powershell
.\.venv\Scripts\python.exe .\scripts\register_minio_views.py --silver-only
.\.venv\Scripts\python.exe .\validation\validate_silver_iceberg.py
~~~

Gate: đủ 12 tháng, snapshot đọc được, không null bắt buộc, không thời gian đảo
ngược, không distance không dương và reconciliation pass.

## 9. Bước 4 — dbt tạo Gold star schema

~~~powershell
.\.venv\Scripts\python.exe .\scripts\register_minio_views.py --prepare-gold
Push-Location .\dbt_nyc
..\.venv\Scripts\dbt.exe debug --profiles-dir .
..\.venv\Scripts\dbt.exe run --profiles-dir . --threads 2
..\.venv\Scripts\dbt.exe test --profiles-dir . --threads 1
Pop-Location
~~~

Output:

~~~text
gold.dim_date
gold.dim_zone
gold.dim_vendor
gold.dim_rate_code
gold.dim_payment
gold.fact_trip
~~~

Gate: dbt run và dbt test đều PASS. Không được có dim_payment_type,
dim_pickup_location, dim_dropoff_location, fct_trips hoặc fct_daily_trips.

## 10. Bước 5 — publish Gold Iceberg

~~~powershell
.\.venv\Scripts\python.exe .\scripts\publish_gold_iceberg.py --replace --fact-by-month --fact-shards 8 --batch-size 200000 --run-id $env:NYC_REBUILD_RUN_ID
~~~

Output: sáu bảng Gold Iceberg dưới s3://lakehouse/iceberg/gold/ và manifest
data/metadata/gold_iceberg_manifest.json.

## 11. Bước 6 — mount Gold vào ClickHouse

~~~powershell
.\.venv\Scripts\python.exe .\scripts\register_minio_views.py
Invoke-WebRequest -UseBasicParsing -Uri 'http://localhost:8123/?query=SHOW%20TABLES%20FROM%20gold'
~~~

Kiểm tra SQL:

~~~sql
SHOW TABLES FROM gold;
SELECT count() FROM gold.fact_trip;
SELECT count() FROM gold.dim_date;
SELECT count() FROM gold.dim_zone;
SELECT count() FROM gold.dim_vendor;
SELECT count() FROM gold.dim_rate_code;
SELECT count() FROM gold.dim_payment;
~~~

ClickHouse chỉ mount Gold từ MinIO để query.

## 12. Power BI

ODBC DSN dùng Host localhost, Port 8123, Database gold, User default và
SSLMode disable. Kết nối Power BI tới các dimension và fact_trip. Tạo quan hệ
dimension một-nhiều fact. Dùng DirectQuery cho fact nếu máy thiếu RAM.

## 13. Chạy toàn bộ pipeline

Sau khi đã kiểm tra từng phase:

~~~powershell
.\scripts\run_pipeline.ps1 -SourceDir D:\DataPlatform\nyc-tlc-data\source -Full
~~~

Lệnh này thực hiện preflight, inventory, ingestion, Silver, DQ, dbt, publish
Gold, mount ClickHouse và maintenance dry-run.

## 14. Điều kiện dừng

Dừng ngay nếu D còn dưới 15 GB, MinIO trả 403/409/503 hoặc
XMinioStorageFull, Iceberg metadata không đọc được, Silver manifest có tháng
failed, dbt relationship test fail hoặc Gold thiếu một trong sáu bảng.

Nếu Silver fail, giữ Bronze và chạy lại Silver. Nếu Gold fail, giữ Silver và chạy
lại dbt hoặc publish Gold. Không xóa source để sửa lỗi.
