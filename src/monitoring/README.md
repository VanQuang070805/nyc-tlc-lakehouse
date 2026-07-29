# Monitoring

Theo dõi từng lần chạy bằng các chỉ số tối thiểu:

- trạng thái từng file và `pipeline_run_id` trong ingestion manifest;
- số file và số bản ghi theo tháng;
- checksum, kích thước và thời gian ingestion;
- số bản ghi hợp lệ, quarantine và duplicate;
- freshness của tháng mới nhất;
- kết quả dbt build/test và reconciliation với nguồn.

Giai đoạn đầu có thể lưu log CSV/JSON trong thư mục local bị Git ignore; khi hệ
thống ổn định mới chuyển sang nền tảng monitoring chuyên dụng.
