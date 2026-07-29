# Orchestration

Giai đoạn đầu dùng PowerShell để giảm tải máy và giảm số service phải chạy.
`scripts/run_pipeline.ps1` là entry point có kiểm soát.

Luồng chuẩn:

1. Preflight Docker, port và dung lượng ổ đĩa.
2. Inventory đúng 12 Parquet và 1 lookup CSV.
3. Chạy Python ingestion: checksum, upload Bronze và manifest.
4. Xây Silver và chạy data quality.
5. Chạy dbt build/test để tạo Gold.
6. Chỉ refresh Power BI khi reconciliation pass.

Có thể thay orchestration bằng Airflow khi cần retry, dependency, lịch chạy và
quan sát DAG ở quy mô lớn hơn. Hiện tại PowerShell + Python nhẹ hơn và phù hợp
với máy local.
