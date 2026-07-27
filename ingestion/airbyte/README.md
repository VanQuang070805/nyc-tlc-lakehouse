# Airbyte ingestion

## Mục tiêu

Airbyte đưa dữ liệu nguồn vào Bronze trên MinIO. Phạm vi một năm gồm 13 đối tượng cần đồng bộ:

- 12 file Yellow Taxi Parquet, mỗi file tương ứng một tháng.
- 1 file `taxi_zone.csv` làm bảng tham chiếu.

## Cách triển khai local

1. Khởi động một HTTP server để Airbyte đọc file:

   `python -m http.server 8080 --directory D:\DataPlatform\nyc-tlc-data\source`

2. Mở Airbyte local tại `http://localhost:8000`.
3. Tạo một File source cho từng file hoặc dùng connector phù hợp với bản Airbyte đang cài.
4. Với container Airbyte, đường dẫn HTTP thường là `http://host.docker.internal:8080/<file-name>`.
5. Tạo destination S3-compatible trỏ tới MinIO:
   - Endpoint từ container: `http://host.docker.internal:9000`.
   - Bucket: `lakehouse`.
   - Prefix Bronze: `bronze/nyc_tlc/`.
6. Chạy tuần tự 13 connection và lưu lại connection ID, job ID, thời điểm chạy, số bản ghi và prefix đích.

## Quy tắc hoàn tất ingestion

Chỉ chuyển sang Silver khi cả 12 tháng và file lookup đều thành công. Nếu một connection lỗi, giữ dữ liệu ở Bronze, ghi nhận lỗi và retry connection đó; không chạy lại toàn bộ pipeline một cách mù quáng.
