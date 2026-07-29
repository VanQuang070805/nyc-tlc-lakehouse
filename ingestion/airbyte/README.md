# Airbyte legacy note

Airbyte is no longer part of the active ingestion path. It is intentionally not
used by the project because the local machine has limited memory.

The active implementation is [`ingestion/python`](../python/README.md), which
uploads the 12 monthly Parquet files and the taxi-zone lookup to MinIO Bronze,
records SHA-256 checksums, and writes a local ingestion manifest.

The existing Airbyte installation may remain on the machine for reference, but
do not open the Airbyte UI or create Airbyte connections for this pipeline.
