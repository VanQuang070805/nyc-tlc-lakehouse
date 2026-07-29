# Data governance

Governance trong project cá nhân được thực hiện bằng các artefact có thể kiểm
tra:

- `config/source_manifest.csv`: danh mục file nguồn và trạng thái xử lý;
- data contract: schema, ý nghĩa cột, định dạng và quy tắc chất lượng;
- metadata: pipeline run ID, ingestion timestamp, source file và checksum;
- lineage: source file -> Python ingestion -> Bronze -> Silver Iceberg ->
  ClickHouse -> dbt Gold -> Power BI;
- access: secrets nằm trong `.env`, không commit lên Git;
- retention: Bronze bất biến; quarantine giữ lỗi để điều tra; Gold chỉ phát
  hành sau kiểm tra.
