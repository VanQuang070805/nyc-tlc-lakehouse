# Silver layer

Silver đọc bản sao Bronze từ MinIO do Python ingestion tạo ra, chuẩn hóa schema
Yellow Taxi, ép kiểu dữ liệu, thêm cột kỹ thuật và ghi thành Apache Iceberg table.

Các cột kỹ thuật tối thiểu:

- `source_month`: tháng nguồn dạng `YYYY-MM`;
- `source_file`: tên file nguồn;
- `pipeline_run_id`: định danh lần chạy;
- `ingestion_ts`: thời điểm nạp;
- `source_checksum`: SHA-256 của file hoặc batch.

Silver phải giữ bản ghi lỗi ở quarantine thay vì âm thầm loại bỏ. Việc ghi
Iceberg cần có kiểm tra schema, partition và số lượng bản ghi trước/sau.
