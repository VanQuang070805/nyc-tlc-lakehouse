# Data governance

Governance trong project cá nhân được thực hiện bằng các artefact có thể kiểm
tra:

- `data/metadata/ingestion_manifest.csv`: danh mục file nguồn và trạng thái xử lý;
- `data/metadata/ingestion_manifest.csv`: audit metadata cho source, checksum, row count,
  thời gian ingest và run ID;
- data contract: schema, ý nghĩa cột, định dạng và quy tắc chất lượng;
- metadata: pipeline run ID, ingestion timestamp, source file và checksum;
- lineage: source file -> Python ingestion -> Bronze MinIO -> Silver Iceberg
  -> dbt compute views -> Gold Iceberg -> ClickHouse external views -> Power BI;
- access: secrets nằm trong `.env`, không commit lên Git;
- retention: Bronze bất biến; quarantine giữ lỗi để điều tra; Gold chỉ phát
  hành sau kiểm tra.

Chạy `dbt docs generate --profiles-dir .` trong `dbt_nyc` để sinh
`target/manifest.json` và `target/catalog.json`. Chạy
`scripts/iceberg_maintenance.py` không có `--confirm` trước để review retention
và orphan candidates.
