# Power BI: hướng dẫn kết nối và xây dashboard

Power BI chỉ đọc dữ liệu sau khi Silver đã qua DQ, ClickHouse đã load thành
công và `dbt build`/`dbt test` đã pass. Không kết nối Power BI trực tiếp vào
Bronze hoặc bảng Silver chưa kiểm tra.

## 1. Input và output

- Input: ClickHouse đang chạy tại `http://localhost:8123`, database `gold`.
- Bảng chính: `gold.fct_daily_trips`.
- Bảng phụ: `gold.dim_zone`, `gold.dim_date`.
- Output: file `.pbix` có semantic model, measures và dashboard.

## 2. Cài/kiểm tra driver

Trên Windows, cài ClickHouse ODBC Driver 64-bit phù hợp với Power BI Desktop.
Mở **ODBC Data Sources (64-bit)** -> tab **System DSN** -> **Add** -> chọn
ClickHouse ODBC Driver. Tạo DSN `NYC_TLC_ClickHouse` với:

| Field | Value |
| --- | --- |
| Host | `localhost` |
| Port | `9002` |
| Database | `gold` |
| User | `default` |
| Password | giá trị trong `.env` |

Bấm **Test Connection**. Nếu driver chỉ có HTTP mode, dùng host `localhost`,
HTTP port `8123` theo màn hình cấu hình của driver; không dùng MinIO port 9001.

## 3. Kết nối trong Power BI

1. Mở Power BI Desktop -> **Get data** -> **ODBC**.
2. Chọn DSN `NYC_TLC_ClickHouse` -> **Connect**.
3. Chọn database `gold`.
4. Chọn `fct_daily_trips`, `dim_zone`, `dim_date`.
5. Chọn **Import** cho báo cáo local nhẹ; chọn **DirectQuery** khi cần truy vấn
   trực tiếp và đã kiểm tra hiệu năng.
6. Bấm **Load**.

Nếu không thấy bảng, chạy trên PowerShell:

```powershell
Invoke-WebRequest -UseBasicParsing http://localhost:8123/ping
Invoke-WebRequest -UseBasicParsing `
  -Uri 'http://localhost:8123/?query=SHOW%20TABLES%20FROM%20gold'
```

## 4. Relationships

Trong **Model view**, tạo các quan hệ sau:

- `dim_date[date_sk]` (1) -> `fct_daily_trips[date_sk]` (*) ; single direction.
- `dim_zone[zone_sk]` (1) -> `fct_daily_trips[pickup_zone_sk]` (*) ;
  single direction.
- Nếu cần tên zone trả khách, tạo bản sao `dim_zone_dropoff` trong dbt hoặc
  dùng hai role-playing dimensions; không nối cùng một dimension theo hai
  đường mơ hồ.

## Gold model note

The lightweight dashboard should use `gold.fct_daily_trips` together with
`gold.dim_date`, `gold.dim_zone`, `gold.dim_payment_type`,
`gold.dim_rate_code` and `gold.dim_vendor`. The detailed `gold.fct_trips` view
has one row per trip and should be used only for drill-through or DirectQuery;
do not Import all 41 million rows on a low-disk machine. Filter
`dim_date[is_2024_reporting_period] = 1` for the main 2024 report.

## 5. Measures DAX

Chọn bảng `fct_daily_trips` -> **New measure** và thêm:

```DAX
Total Trips = SUM ( fct_daily_trips[trip_count] )

Total Distance = SUM ( fct_daily_trips[total_distance] )

Total Fare = SUM ( fct_daily_trips[total_fare_amount] )

Total Revenue = SUM ( fct_daily_trips[total_amount] )

Average Fare per Trip = DIVIDE ( [Total Fare], [Total Trips] )

Average Distance per Trip = DIVIDE ( [Total Distance], [Total Trips] )
```

## 6. Trang dashboard tối thiểu

Tạo slicer `dim_date[date_day]`, `dim_zone[borough]` và các visual:

1. Cards: Total Trips, Total Revenue, Average Fare per Trip.
2. Line chart: `dim_date[date_day]` và Total Trips.
3. Bar chart: `dim_zone[borough]` và Total Trips.
4. Table: date, pickup zone, trips, distance, revenue.

Sau khi refresh, đối chiếu tổng số chuyến với query ClickHouse. Nếu số liệu
khác, dừng refresh và kiểm tra lại DQ/reconciliation trước khi trình bày.

## 7. Refresh và bàn giao

Chỉ refresh sau khi chạy lại các gate trong `docs/end-to-end.md`. Lưu file vào
`powerbi/NYC_TLC_Lakehouse.pbix` nếu được phép lưu file nhị phân trong môi
trường làm việc; không commit password hay connection string có secret.
