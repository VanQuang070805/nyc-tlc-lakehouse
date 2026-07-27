# Monitoring

Theo dõi từng lần chạy bằng các chỉ số tối thiểu:

- trạng thái connection/job Airbyte;
- số file và số bản ghi theo tháng;
- thời gian ingestion và transformation;
- số bản ghi hợp lệ, quarantine và duplicate;
- freshness của tháng mới nhất;
- kết quả dbt build/test và reconciliation với nguồn.

Giai đoạn đầu có thể lưu log dạng CSV/JSONL trong thư mục local bị Git ignore; khi hệ thống ổn định mới chuyển sang nền tảng monitoring chuyên dụng.
