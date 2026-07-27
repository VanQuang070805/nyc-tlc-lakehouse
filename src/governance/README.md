# Data governance

Governance trong project cá nhân được thực hiện bằng các artefact có thể kiểm tra:

- `config/source_manifest.csv`: danh mục file nguồn và trạng thái xử lý.
- Data contract: schema, ý nghĩa cột, định dạng, quy tắc chất lượng.
- Metadata: pipeline run ID, ingestion timestamp, source file và checksum.
- Lineage: source file -> Bronze -> Silver Iceberg -> ClickHouse -> dbt Gold -> Power BI.
- Access: secrets nằm trong `.env`, không commit lên Git; MinIO bucket và ClickHouse được giới hạn ở môi trường local.
- Retention: Bronze bất biến; quarantine giữ lỗi để điều tra; Gold chỉ phát hành sau kiểm tra.
